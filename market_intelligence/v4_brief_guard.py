"""V4 Layer 1 five-defense publication guard: citations, mismatch, time-travel, 4D permissions & entity/leak control."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
import re
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v3_calendar import session_close_utc
from .v3_transport import normalize_utc_key
from .v4_snapshot import (
    FORBIDDEN_DIRECTIONAL_GRADES,
    evaluate_license_permissions,
    recompute_snapshot_identity,
    validate_research_claim,
)

# Citation tag pattern inside Standard Brief, e.g. [M1], [E1], [E12]
_CITATION_TAG_RE = re.compile(r"\[([ME]\d+)\]")

# URLs & auth query parameters
_URL_RE = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
_AUTH_URL_PARAM_RE = re.compile(r"[?&](?:token|api[_-]?key|key|secret|signature|sig|auth)=", re.IGNORECASE)

# Internal IDs / paths / secret / internal sector code patterns
_INTERNAL_ID_RE = re.compile(r"(?:\bev3-[0-9a-f]{8,}\b|\bsnap_\d{8}_[a-z]+_[0-9a-f]{8,}\b|\b(?:ev|mkt):[A-Za-z0-9_:\-]{2,})")
_INTERNAL_SECTOR_CODE_RE = re.compile(r"(?<![A-Za-z0-9_])SW_[A-Z0-9_]{2,}(?![A-Za-z0-9_])")
_LOCAL_PATH_RE = re.compile(r"(?:[A-Za-z]:\\(?:Users|Windows|Program Files|AppData)[^\s\]\"']*|\b[^\s/\\]+\.sqlite3\b)", re.IGNORECASE)
_SECRET_LITERAL_RE = re.compile(r"(?:\bsk-[A-Za-z0-9]{16,}\b|\bBearer\s+[A-Za-z0-9._\-]{16,}\b|\b(?:DEEPSEEK_API_KEY|TUSHARE_TOKEN|DATA369_API_KEY)\s*=\s*\S+)", re.IGNORECASE)

# Explicit media/source attribution phrases (blocks attribution noise while ALLOWING verified company subjects like 东方财富/同花顺!)
_ZH_ATTRIBUTION_RE = re.compile(
    r"(?:(?:据|引自|来源(?:于)?[:：]?|摘自|转自|报道称|消息来源[:：]?)\s*(?:新浪财经|东方财富(?:网)?|同花顺|华尔街见闻|巨潮资讯(?:网)?|财联社|彭博|路透|万得|Wind|Tushare|AkShare|美联储官网|港交所官网|英伟达官网)|(?:新浪财经|东方财富网|华尔街见闻|财联社|巨潮资讯网)(?:讯|报道|消息|快讯)|(?:tushare|akshare|data369|api\.369\.top|swsresearch|cninfo\.com\.cn|eastmoney\.com|sina\.com\.cn|wallstreetcn\.com))",
    re.IGNORECASE,
)
_EN_ATTRIBUTION_RE = re.compile(
    r"(?:\b(?:According to|Source|Per|Reported by|Via)\s*[:：]?\s*(?:Sina|Eastmoney|Wallstreetcn|CNINFO|Bloomberg|Reuters|Tushare|AkShare|Federal Reserve|HKEX|NVIDIA|BLS)\b)",
    re.IGNORECASE,
)

# Forbidden raw index / ranking table headers in Layer 1 & Layer 2 (BLUEPRINT_V4 §4.1)
_RAW_MARKET_TABLE_RE = re.compile(
    r"(?:大盘点位表|指数点位|今日涨跌榜|板块涨跌榜|领涨前五|跌幅前三|涨跌幅排行|\|\s*指数名称\s*\|\s*收盘(?:点位|价)\s*\|)",
    re.IGNORECASE,
)

# Forbidden Layer 2 directional ratings (ALL L1-L5 including L3 and Markdown italics _L3_!) or advisory sizing inside Layer 1 intelligence_core (P1-06/P1-07)
# Only exclude alnum-adjacent underscores in snake_case identifiers like `akshare_sw_l1_valuation`!
_FORBIDDEN_LAYER2_OR_ADVISORY_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?<![A-Za-z0-9]_)L[1-5](?![A-Za-z0-9]|_[A-Za-z0-9])|目标价\s*[:：]?\s*\d|建议买入|强烈买入|建议卖出|止盈位|止损位|仓位\s*[:：]?\s*\d+%|自动下单|券商下单)",
    re.IGNORECASE,
)

# A-share 6-digit stock code detector (bare, prefixed SH600519/SZ300059/BJ830001, suffixed 600519.SH/600519SH, or hyphen-attached) (P1-07)
_STOCK_CODE_RE = re.compile(
    r"(?:(?<![0-9A-Za-z])(?:SH|SZ|BJ)\s*(?:00|30|60|68|83|87|43|92)\d{4}(?![0-9A-Za-z])|(?<![0-9A-Za-z])(?:00|30|60|68|83|87|43|92)\d{4}(?:\.?(?:SH|SZ|BJ))?(?![0-9A-Za-z]))",
    re.IGNORECASE,
)
_BARE_6DIGIT_RE = re.compile(r"(?:00|30|60|68|83|87|43|92)\d{4}")
_CONTROLLED_SLOT_RE = re.compile(r"<!--\s*V4_ENTITY_SLOT_START\s*-->(.*?)<!--\s*V4_ENTITY_SLOT_END\s*-->", re.DOTALL)
_SLOT_ENTRY_RE = re.compile(r"^-\s*([^\s（(：:]+)\s*[（(]\s*((?:00|30|60|68|83|87|43|92)\d{4})\s*[）)]\s*(?:[：:](.*))?$")

# Unsubstantiated consensus claim & semantically separated sector metric checks (P1-02, P1-03)
_CONSENSUS_CLAIM_RE = re.compile(r"(?:超(?:过)?(?:市场)?一致预期|低于(?:市场)?一致预期|大超一致预期|市场普遍预期)")
_POST_CLOSE_INTRADAY_PROSE_RE = re.compile(
    r"(?:盘后.{0,18}(?:导致|推动|引发|拉升|带动|解释).{0,18}(?:盘中|午盘|早盘|尾盘|日内)|(?:盘中|午盘|早盘|尾盘|日内).{0,18}(?:源于|源自|归因于|受|因).{0,18}盘后)",
    re.IGNORECASE,
)
_BREADTH_UP_COUNT_RE = re.compile(r"31\s*个(?:申万)?(?:一级)?行业中?(?:有)?\s*(\d+)\s*个上涨")
_SECTOR_EXCESS_PCT_RE = re.compile(r"(?:超额收益|相对超额|相对基准超额|超额)(?:为|达|约|高达|低至)?\s*([+-]?\d+(?:\.\d+)?)\s*(?:%|个百分点)")
_SECTOR_RAW_PCT_RE = re.compile(r"(?<!超额)(涨跌幅|涨幅|跌幅)(?:为|达|约|高达|低至)?\s*([+-]?\d+(?:\.\d+)?)\s*(?:%|个百分点)")
_LEADING_STOCK_SHELL_STRIP_RE = re.compile(r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]\s*")
MAX_QUICK_SUMMARY_PROSE_CHARS = 320


def _dec_opt(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        d = Decimal(str(val))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def _strip_controlled_slots(text: str) -> tuple[str, list[str]]:
    slots = _CONTROLLED_SLOT_RE.findall(text)
    outside = _CONTROLLED_SLOT_RE.sub("", text)
    return outside, slots


def check_no_fabricated_citation(
    *,
    quick_summary: str,
    standard_brief: str,
    verification_appendix: str,
    citation_map: Mapping[str, str],
    evidence_registry: Mapping[str, Mapping[str, Any]],
) -> list[str]:
    """Defense 1: Every tag in Standard Brief & Appendix MUST resolve to real frozen evidence_registry entries; zero IDs/URLs in Quick Summary."""
    errors: list[str] = []

    # Quick Summary MUST have zero citation tags, zero URLs, zero internal IDs
    if _CITATION_TAG_RE.search(quick_summary):
        errors.append("defense1_quick_summary_contains_citation_tag")
    if _URL_RE.search(quick_summary):
        errors.append("defense1_quick_summary_contains_url")
    if _INTERNAL_ID_RE.search(quick_summary):
        errors.append("defense1_quick_summary_contains_internal_id")

    # Standard Brief tags must resolve cleanly to citation_map -> evidence_registry
    brief_tags = set(_CITATION_TAG_RE.findall(standard_brief))
    for tag in sorted(brief_tags):
        ev_ref = citation_map.get(tag)
        if not ev_ref:
            errors.append(f"defense1_fabricated_citation_tag:[{tag}]")
            continue
        if ev_ref not in evidence_registry:
            errors.append(f"defense1_citation_ref_not_in_registry:{ev_ref}")

    # Every entry in citation_map must resolve in evidence_registry and appear in verification_appendix
    for tag, ev_ref in citation_map.items():
        if ev_ref not in evidence_registry:
            errors.append(f"defense1_citation_map_unresolved:{tag}->{ev_ref}")
        if f"[{tag}]" not in verification_appendix:
            errors.append(f"defense1_appendix_missing_citation_entry:[{tag}]")

    # P1-06: Also check Verification Appendix for fabricated reverse citation tags (e.g. [E999]) & unverified URLs!
    app_tags = set(_CITATION_TAG_RE.findall(verification_appendix))
    for tag in sorted(app_tags):
        if tag not in citation_map:
            errors.append(f"defense1_appendix_fabricated_citation_tag:[{tag}]")
    registered_locators = {
        str(m.get("locator") or "").strip()
        for m in evidence_registry.values()
        if isinstance(m, Mapping) and str(m.get("locator") or "").strip()
    }
    for url_m in _URL_RE.findall(verification_appendix):
        clean_u = url_m.rstrip(".,;:）】]」'\"")
        if clean_u not in registered_locators:
            errors.append(f"defense1_appendix_unverified_url:{clean_u[:60]}")

    # Standard Brief prose must not contain raw URLs (URLs belong only in Appendix if permitted)
    if _URL_RE.search(standard_brief):
        errors.append("defense1_standard_brief_contains_raw_url")
    if _INTERNAL_ID_RE.search(standard_brief):
        errors.append("defense1_standard_brief_contains_internal_id")

    return errors


def check_no_citation_mismatch(
    *,
    snapshot: Mapping[str, Any],
    approved_claims: Sequence[Mapping[str, Any]],
    quick_summary: str,
    standard_brief: str,
    verification_appendix: str,
    expected_snapshot_id: str,
    expected_snapshot_digest: str,
) -> list[str]:
    """Defense 2: Verify same-snapshot lineage across all 3 layers, claim-evidence subject/direction/benchmark consistency."""
    errors: list[str] = []
    if str(snapshot.get("snapshot_id") or "") != expected_snapshot_id:
        errors.append("defense2_snapshot_id_mismatch")
    if str(snapshot.get("snapshot_digest") or "") != expected_snapshot_digest:
        errors.append("defense2_snapshot_digest_mismatch")
    if expected_snapshot_id not in verification_appendix or expected_snapshot_digest[:16] not in verification_appendix:
        errors.append("defense2_appendix_missing_same_snapshot_anchor")

    ev_reg = snapshot.get("evidence_registry") or {}
    events_by_id: dict[str, Mapping[str, Any]] = {}
    for cand in ((snapshot.get("events_analysis") or {}).get("all_candidates") or []):
        events_by_id[str(cand["event_id"])] = cand
        for mid in (cand.get("merged_event_ids") or []):
            if mid:
                events_by_id[str(mid)] = cand

    for claim in approved_claims:
        cid = str(claim.get("claim_id") or "unknown")
        if str(claim.get("grade") or "") in FORBIDDEN_DIRECTIONAL_GRADES:
            errors.append(f"defense2_claim_carries_forbidden_l1_l5:{cid}")
        subj = str(claim.get("subject_id") or "")
        refs = list(claim.get("evidence_refs") or [])
        if not refs:
            errors.append(f"defense2_claim_empty_refs:{cid}")
            continue

        # Verify each referenced event actually matches subject/sector & does not claim consensus without benchmark
        has_verified_bm_for_claim = False
        for r in refs:
            meta = ev_reg.get(r)
            if not isinstance(meta, Mapping):
                errors.append(f"defense2_claim_ref_not_in_registry:{cid}:{r}")
                continue
            if meta.get("evidence_kind") == "event":
                ev_id = str(meta.get("event_id") or "")
                ev_obj = events_by_id.get(ev_id)
                if ev_obj is not None:
                    ev_ids_set = {str(ev_obj["event_id"])} | {str(m) for m in (ev_obj.get("merged_event_ids") or [])}
                    ev_sectors = set(str(s) for s in (ev_obj.get("impact_sectors") or []))
                    # Subject mismatch check: SW_* claim citing an event with non-empty disjoint sectors!
                    if subj.startswith("SW_") and ev_sectors and subj not in ev_sectors:
                        errors.append(f"defense2_sector_subject_mismatch:{cid}:{subj}!={sorted(ev_sectors)}")
                    # Event subject mismatch check
                    if subj not in ("A_SHARE_MARKET",) and not subj.startswith("SW_") and subj in events_by_id and subj not in ev_ids_set:
                        errors.append(f"defense2_event_subject_mismatch:{cid}:{subj}")
                    # Low-credibility or unverified event cannot back a verified_fact claim!
                    if claim.get("grade") == "verified_fact" and (
                        ev_obj.get("decision") == "unverified_queue"
                        or int((ev_obj.get("scores_6d") or {}).get("C", 0)) < 2
                    ):
                        errors.append(f"defense2_unverified_event_claimed_as_verified_fact:{cid}")
                    if ev_obj.get("has_verified_expectation_benchmark") is True:
                        has_verified_bm_for_claim = True

        stmt = str(claim.get("statement") or "")
        if _CONSENSUS_CLAIM_RE.search(stmt) and not has_verified_bm_for_claim:
            errors.append(f"defense2_fabricated_consensus_claim_without_benchmark:{cid}")

    # Also verify consensus wording, market breadth counts, sector numbers & post-close intraday prose (P1-02 & P1-03)
    mkt_an = snapshot.get("market_analysis") or {}
    actual_up = mkt_an.get("up_sector_count")
    if actual_up is not None:
        for lname, prose in (("quick_summary", quick_summary), ("standard_brief", standard_brief)):
            for m in _BREADTH_UP_COUNT_RE.finditer(prose):
                if int(m.group(1)) != int(actual_up):
                    errors.append(f"defense2_market_breadth_number_mismatch:{lname}:{m.group(1)}!={actual_up}")

    sectors_by_code = {str(s["sector_code"]): s for s in (mkt_an.get("sectors") or [])}

    def _sector_excess_nums(sec_row: Mapping[str, Any]) -> list[Decimal]:
        return [
            d
            for d in (
                _dec_opt(sec_row.get("r1_pct_exact") or sec_row.get("r1_pct")),
                _dec_opt(sec_row.get("r5_pct_exact") or sec_row.get("r5_pct")),
                _dec_opt(sec_row.get("r20_pct_exact") or sec_row.get("r20_pct")),
                _dec_opt(sec_row.get("delta_r5_pct_exact") or sec_row.get("delta_r5_pct")),
            )
            if d is not None
        ]

    def _raw_pct_matches_sign(label: str, claimed_d: Decimal, sec_row: Mapping[str, Any]) -> bool:
        """Enforce directional sign semantics: '涨幅' requires non-negative pct_change; '跌幅' requires negative pct_change (P1-03)!"""
        actual = _dec_opt(sec_row.get("pct_change_pct_exact") or sec_row.get("pct_change_pct"))
        if actual is None:
            return True
        if label == "涨幅":
            return actual >= 0 and abs(claimed_d - actual) <= Decimal("0.05")
        if label == "跌幅":
            return actual < 0 and (abs(claimed_d - actual) <= Decimal("0.05") or abs(claimed_d - (-actual)) <= Decimal("0.05"))
        return abs(claimed_d - actual) <= Decimal("0.05")

    for claim in approved_claims:
        cid = str(claim.get("claim_id") or "unknown")
        subj = str(claim.get("subject_id") or "")
        stmt = str(claim.get("statement") or "")
        if subj.startswith("SW_") and subj in sectors_by_code:
            sec_row = sectors_by_code[subj]
            ex_nums = _sector_excess_nums(sec_row)
            # P1-03: Semantically separate excess return vs raw pct_change AND enforce gain/drop direction!
            for pm in _SECTOR_EXCESS_PCT_RE.finditer(stmt):
                claimed_d = _dec_opt(pm.group(1))
                if claimed_d is not None and ex_nums:
                    if not any(abs(claimed_d - vn) <= Decimal("0.05") for vn in ex_nums):
                        errors.append(f"defense2_market_excess_mismatch:{cid}:{subj}:{claimed_d}")
            for pm in _SECTOR_RAW_PCT_RE.finditer(stmt):
                lbl = pm.group(1)
                claimed_d = _dec_opt(pm.group(2))
                if claimed_d is not None and not _raw_pct_matches_sign(lbl, claimed_d, sec_row):
                    errors.append(f"defense2_market_raw_pct_mismatch:{cid}:{subj}:{lbl}:{claimed_d}")
        if _POST_CLOSE_INTRADAY_PROSE_RE.search(stmt):
            errors.append(f"defense2_post_close_intraday_prose_claim:{cid}")

    # P1-03: Also verify sector excess/raw percentage claims per clause (never pool across swapped sectors on same line)!
    all_excess_union: list[Decimal] = []
    sectors_by_name: dict[str, Mapping[str, Any]] = {}
    for sec_row in sectors_by_code.values():
        nm = str(sec_row.get("name_zh") or "").strip()
        if nm:
            sectors_by_name[nm] = sec_row
        all_excess_union.extend(_sector_excess_nums(sec_row))
    all_sec_rows = list(sectors_by_code.values())

    for lname, prose in (("quick_summary", quick_summary), ("standard_brief", standard_brief)):
        if _POST_CLOSE_INTRADAY_PROSE_RE.search(prose):
            errors.append(f"defense2_post_close_intraday_prose:{lname}")
        for line in prose.splitlines():
            if line.startswith("|") or line.startswith("#"):
                continue
            for sentence in re.split(r"[；;。]", line):
                if not sentence.strip():
                    continue
                last_sec_row: Mapping[str, Any] | None = None
                for clause in re.split(r"[，,]", sentence):
                    if not clause.strip():
                        continue
                    # Carry forward nearest preceding sector across commas within the same sentence, reset at `;` / `。` (P1-03)!
                    for pm in _SECTOR_EXCESS_PCT_RE.finditer(clause):
                        claimed_d = _dec_opt(pm.group(1))
                        if claimed_d is None:
                            continue
                        prefix = clause[: pm.start()]
                        nearest = max(
                            ((prefix.rfind(nm), row) for nm, row in sectors_by_name.items() if nm in prefix),
                            key=lambda x: x[0],
                            default=(-1, None),
                        )
                        target_row = nearest[1] if nearest[1] is not None else last_sec_row
                        if target_row is not None:
                            pool = _sector_excess_nums(target_row)
                        else:
                            matched_clause = [row for nm, row in sectors_by_name.items() if nm in clause]
                            pool = [d for row in matched_clause for d in _sector_excess_nums(row)] if matched_clause else all_excess_union
                        if pool and not any(abs(claimed_d - vn) <= Decimal("0.05") for vn in pool):
                            errors.append(f"defense2_prose_excess_mismatch:{lname}:{claimed_d}")
                    for pm in _SECTOR_RAW_PCT_RE.finditer(clause):
                        lbl = pm.group(1)
                        claimed_d = _dec_opt(pm.group(2))
                        if claimed_d is None:
                            continue
                        prefix = clause[: pm.start()]
                        nearest = max(
                            ((prefix.rfind(nm), row) for nm, row in sectors_by_name.items() if nm in prefix),
                            key=lambda x: x[0],
                            default=(-1, None),
                        )
                        target_row = nearest[1] if nearest[1] is not None else last_sec_row
                        if target_row is not None:
                            rows_check = [target_row]
                        else:
                            matched_clause = [row for nm, row in sectors_by_name.items() if nm in clause]
                            rows_check = matched_clause if matched_clause else all_sec_rows
                        if rows_check and not any(_raw_pct_matches_sign(lbl, claimed_d, row) for row in rows_check):
                            errors.append(f"defense2_prose_raw_pct_mismatch:{lname}:{lbl}:{claimed_d}")
                    clause_last = max(
                        ((clause.rfind(nm), row) for nm, row in sectors_by_name.items() if nm in clause),
                        key=lambda x: x[0],
                        default=(-1, None),
                    )
                    if clause_last[1] is not None:
                        last_sec_row = clause_last[1]

    any_bm = any(
        bool(e.get("has_verified_expectation_benchmark"))
        for e in ((snapshot.get("events_analysis") or {}).get("all_candidates") or [])
    )
    if not any_bm:
        if _CONSENSUS_CLAIM_RE.search(quick_summary) or _CONSENSUS_CLAIM_RE.search(standard_brief):
            errors.append("defense2_prose_claims_consensus_without_verified_benchmark")

    return errors


def check_no_time_travel(
    *,
    snapshot: Mapping[str, Any],
    approved_claims: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Defense 3: Re-validate every claim & registered evidence against as_of_utc & pre_close/post_close dual window."""
    errors: list[str] = []
    td = str(snapshot["trade_date"])
    cutoff = normalize_utc_key(str(snapshot["as_of_utc"]))
    close_utc = normalize_utc_key(session_close_utc(td))
    ev_reg = snapshot.get("evidence_registry") or {}
    is_bf_snap = str(snapshot.get("replay_tag") or "") == "backfill_assisted_replay"

    for ref, meta in ev_reg.items():
        if not isinstance(meta, Mapping):
            errors.append(f"defense3_invalid_registry_entry:{ref}")
            continue
        pub_raw = meta.get("published_at_utc")
        rec_raw = meta.get("received_at_utc")
        if type(pub_raw) is not str or type(rec_raw) is not str:
            errors.append(f"defense3_missing_timestamps:{ref}")
            continue
        try:
            pub_u = normalize_utc_key(pub_raw)
            rec_u = normalize_utc_key(rec_raw)
        except Invalid:
            errors.append(f"defense3_invalid_timestamps:{ref}")
            continue
        is_bf_mkt = bool(is_bf_snap and meta.get("evidence_kind") == "market" and meta.get("backfill_assisted") is True)
        is_impl_pub = bool(is_bf_mkt and meta.get("has_explicit_published_at") is False)
        if pub_u > cutoff and not is_impl_pub:
            errors.append(f"defense3_published_after_cutoff:{ref}")
        if rec_u > cutoff and not is_bf_mkt:
            errors.append(f"defense3_received_after_cutoff:{ref}")

    for claim in approved_claims:
        cid = str(claim.get("claim_id") or "unknown")
        try:
            validate_research_claim(claim, evidence_registry=ev_reg, as_of_utc=cutoff, trade_date=td)
        except Invalid as exc:
            errors.append(f"defense3_claim_time_window_violation:{cid}:{exc}")
            continue
        if claim.get("kind") == "attribution" and claim.get("time_window") == "pre_close":
            for r in (claim.get("evidence_refs") or []):
                meta = ev_reg.get(r)
                if isinstance(meta, Mapping) and meta.get("evidence_kind") == "event":
                    if normalize_utc_key(str(meta["published_at_utc"])) > close_utc:
                        errors.append(f"defense3_post_close_event_in_pre_close_attribution:{cid}:{r}")

    return errors


def check_no_4d_permission_confusion(
    *,
    evidence_registry: Mapping[str, Mapping[str, Any]],
    displayed_evidence_refs: Sequence[str],
    outbound_evidence_refs: Sequence[str] = (),
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> list[str]:
    """Defense 4: Independently audit local_storage, personal_display, model_outbound & external_redistribution."""
    errors: list[str] = []

    def _permitted(meta: Mapping[str, Any], purpose: str) -> bool:
        if bool(meta.get("has_missing_domain_license")):
            return False
        lics = meta.get("source_licenses") or []
        if not lics:
            return False
        if permission_policy is not None:
            return bool(evaluate_license_permissions(lics, purpose, policy=permission_policy)["allowed"])
        perms = meta.get("permissions")
        return isinstance(perms, Mapping) and perms.get(purpose) is True

    # 1. All stored registry entries must permit local_storage
    for ref, meta in evidence_registry.items():
        if not isinstance(meta, Mapping) or not _permitted(meta, "local_storage"):
            errors.append(f"defense4_local_storage_denied:{ref}")

    # 2. All displayed citations (Brief / Appendix) must permit personal_display
    for ref in displayed_evidence_refs:
        meta = evidence_registry.get(ref)
        if not isinstance(meta, Mapping) or not _permitted(meta, "personal_display"):
            errors.append(f"defense4_personal_display_denied:{ref}")

    # 3. All model-outbound refs must permit model_outbound
    for ref in outbound_evidence_refs:
        meta = evidence_registry.get(ref)
        if not isinstance(meta, Mapping) or not _permitted(meta, "model_outbound"):
            errors.append(f"defense4_model_outbound_denied:{ref}")

    return errors


def check_no_sensitive_leak_or_entity_misblock(
    *,
    quick_summary: str,
    standard_brief: str,
    verification_appendix: str,
    active_secrets: Sequence[str] = (),
    allowed_slot_stock_codes: Sequence[str] = (),
    verified_security_master: Mapping[str, str] | None = None,
    forbidden_display_snippets: Sequence[str] = (),
    model_free_texts: Sequence[str] = (),
) -> list[str]:
    """Defense 5: Block secrets, local paths, auth URLs, raw index tables, L1-L5, attribution noise & unslotted stock codes.

    Structured entity vs attribution distinction (BLUEPRINT_V4 §4.3):
    - Verified listed company subject names (e.g., `东方财富`, `同花顺`) are ALLOWED as business subjects.
    - Explicit media attribution phrases (e.g., `据东方财富报道`, `东方财富网讯`, `Source: Eastmoney`) are BLOCKED in Quick Summary & Standard Brief.
    """
    errors: list[str] = []
    all_layers = (
        ("quick_summary", quick_summary),
        ("standard_brief", standard_brief),
        ("verification_appendix", verification_appendix),
    )

    # 1. Hard secret, auth URL & local filesystem path scan across ALL 3 layers (min snippet length = 4 for P1-04!)
    clean_secrets = [s for s in active_secrets if isinstance(s, str) and len(s) >= 6]
    for lname, content in all_layers:
        for sec in clean_secrets:
            if sec in content:
                errors.append(f"defense5_active_secret_leaked:{lname}")
                break
        if _SECRET_LITERAL_RE.search(content):
            errors.append(f"defense5_secret_pattern_leaked:{lname}")
        if _AUTH_URL_PARAM_RE.search(content):
            errors.append(f"defense5_authenticated_url_leaked:{lname}")
        if _LOCAL_PATH_RE.search(content):
            errors.append(f"defense5_local_path_leaked:{lname}")
        for snip in forbidden_display_snippets:
            if isinstance(snip, str) and len(snip) >= 2 and snip in content:
                errors.append(f"defense5_unpermitted_text_snippet_leaked:{lname}")
                break

    # 2. Quick Summary & Standard Brief: forbid media attribution noise, raw index/ranking tables, Layer 2 L1-L5 & advisory
    for lname, content in (("quick_summary", quick_summary), ("standard_brief", standard_brief)):
        if _ZH_ATTRIBUTION_RE.search(content) or _EN_ATTRIBUTION_RE.search(content):
            errors.append(f"defense5_source_attribution_noise:{lname}")
        if _RAW_MARKET_TABLE_RE.search(content):
            errors.append(f"defense5_raw_market_table_forbidden:{lname}")
        if _FORBIDDEN_LAYER2_OR_ADVISORY_RE.search(content):
            errors.append(f"defense5_layer2_or_advisory_forbidden_in_core:{lname}")
        if _INTERNAL_SECTOR_CODE_RE.search(content):
            errors.append(f"defense5_internal_sector_code_leaked:{lname}")

    # P1-06: Also forbid L1-L5, advisory, and stock codes inside model-generated free text & appendix review section!
    if _FORBIDDEN_LAYER2_OR_ADVISORY_RE.search(verification_appendix):
        errors.append("defense5_layer2_or_advisory_forbidden_in_appendix")
    if "## 4. 动态模型审校" in verification_appendix:
        rev_sec = verification_appendix.split("## 4. 动态模型审校", 1)[1]
        if _STOCK_CODE_RE.search(rev_sec):
            errors.append("defense5_stock_code_forbidden_in_appendix_review")
    for m_txt in model_free_texts:
        if isinstance(m_txt, str):
            if _FORBIDDEN_LAYER2_OR_ADVISORY_RE.search(m_txt):
                errors.append("defense5_model_text_contains_layer2_or_advisory")
            if _STOCK_CODE_RE.search(m_txt):
                errors.append("defense5_model_text_contains_stock_code")

    # P2-01: Check Quick Summary length cap (excluding Markdown header line)
    qs_body = "\n".join(line for line in quick_summary.splitlines() if not line.startswith("#")).strip()
    if len(qs_body) > MAX_QUICK_SUMMARY_PROSE_CHARS:
        errors.append(f"defense5_quick_summary_exceeds_char_cap:{len(qs_body)}>{MAX_QUICK_SUMMARY_PROSE_CHARS}")

    # 3. Stock code control: ZERO stock codes in Quick Summary; in Standard Brief ONLY inside certified controlled entity slots!
    if _STOCK_CODE_RE.search(quick_summary):
        errors.append("defense5_stock_code_forbidden_in_quick_summary")

    outside_brief, slot_blocks = _strip_controlled_slots(standard_brief)
    if _STOCK_CODE_RE.search(outside_brief):
        errors.append("defense5_unslotted_stock_code_in_standard_brief")

    allowed_codes_set = {str(c).strip() for c in allowed_slot_stock_codes if str(c).strip()}
    for slot_text in slot_blocks:
        found_raw = _STOCK_CODE_RE.findall(slot_text)
        if found_raw and verified_security_master is None:
            # P1-07: Standalone guard MUST require verified_security_master whenever a controlled slot carries stock codes!
            errors.append("defense5_slot_requires_verified_security_master")
        for token in found_raw:
            bm = _BARE_6DIGIT_RE.search(token)
            code = bm.group(0) if bm else token
            if code not in allowed_codes_set:
                errors.append(f"defense5_uncertified_stock_code_in_slot:{code}")
            elif verified_security_master is not None and code not in verified_security_master:
                errors.append(f"defense5_slot_code_missing_from_security_master:{code}")
        # P1-07: Strict per-line slot validation — EVERY bullet line (`- ...`) or coded line MUST match canonical `- 公司名（6位代码）：无代码备注`!
        for raw_ln in slot_text.splitlines():
            ln = raw_ln.strip()
            if not ln:
                continue
            if not (ln.startswith("-") or _STOCK_CODE_RE.search(ln)):
                continue
            m_entry = _SLOT_ENTRY_RE.match(ln)
            if not m_entry:
                errors.append("defense5_slot_line_format_invalid")
                continue
            cname, code, note_tail = m_entry.group(1), m_entry.group(2), (m_entry.group(3) or "")
            if _STOCK_CODE_RE.search(note_tail):
                errors.append(f"defense5_slot_note_forbids_stock_code:{code}")
            if verified_security_master is not None:
                expected_name = verified_security_master.get(code)
                if not expected_name or cname.strip() != expected_name.strip():
                    errors.append(f"defense5_slot_entity_master_mismatch:{cname}({code})!={expected_name}")
        if _FORBIDDEN_LAYER2_OR_ADVISORY_RE.search(slot_text):
            errors.append("defense5_advisory_forbidden_in_entity_slot")

    return errors


def guard_v4_brief_bundle(
    *,
    snapshot: Mapping[str, Any],
    review_result: Mapping[str, Any],
    quick_summary: str,
    standard_brief: str,
    verification_appendix: str,
    citation_map: Mapping[str, str],
    displayed_evidence_refs: Sequence[str],
    active_secrets: Sequence[str] = (),
    allowed_slot_stock_codes: Sequence[str] = (),
    verified_security_master: Mapping[str, str] | None = None,
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> dict[str, Any]:
    """Run all 5 mandatory V4 publication defenses + recompute snapshot identity; fail closed with Invalid on any violation."""
    ev_reg = snapshot.get("evidence_registry")
    if not isinstance(ev_reg, Mapping):
        raise Invalid("v4_guard_missing_evidence_registry")

    # P1-05: Recompute frozen snapshot identity so silent mutation of snapshot fields with stale digest is ALWAYS caught!
    recomputed_sid, recomputed_dig = recompute_snapshot_identity(snapshot)
    expected_sid = str(snapshot.get("snapshot_id") or "")
    expected_dig = str(snapshot.get("snapshot_digest") or "")
    if expected_sid != recomputed_sid or expected_dig != recomputed_dig:
        raise Invalid("v4_guard_snapshot_identity_tampered")
    if str(review_result.get("snapshot_id") or "") != expected_sid or str(review_result.get("snapshot_digest") or "") != expected_dig:
        raise Invalid("v4_guard_review_snapshot_lineage_mismatch")

    approved_claims = list(review_result.get("approved_claims") or [])
    dropped_claims = list(review_result.get("dropped_claims") or [])
    outbound_refs = list((review_result.get("outbound_stats") or {}).get("allowed_evidence_refs") or [])
    if int(review_result.get("llm_posts_used", 0)) == 0:
        outbound_refs = []

    forbidden_display_snippets: list[str] = []
    for ref, meta in ev_reg.items():
        if not isinstance(meta, Mapping):
            continue
        perms = meta.get("permissions")
        if not (isinstance(perms, Mapping) and perms.get("personal_display") is True):
            t_raw = str(meta.get("title") or "").strip()
            if len(t_raw) >= 2:
                forbidden_display_snippets.append(t_raw[:48])
                # P1-04: Also register shell-stripped & "公司 - 正文" / "公司：正文" body (min length 2!) so short/stripped titles never leak!
                t_stripped = _LEADING_STOCK_SHELL_STRIP_RE.sub("", t_raw).strip()
                if len(t_stripped) >= 2 and t_stripped != t_raw:
                    forbidden_display_snippets.append(t_stripped[:48])
                for sep in (" - ", "：", ":"):
                    if sep in t_stripped:
                        tail = t_stripped.split(sep, 1)[1].strip()
                        if len(tail) >= 2:
                            forbidden_display_snippets.append(tail[:48])

    model_free_texts: list[str] = []
    for c in approved_claims + dropped_claims:
        for fk in ("statement", "invalidation", "review_counterargument", "review_reason"):
            if isinstance(c.get(fk), str):
                model_free_texts.append(str(c[fk]))
    for v in (review_result.get("reviewer_verdicts") or []):
        if isinstance(v, Mapping):
            for fk in ("counterargument", "reason"):
                if isinstance(v.get(fk), str):
                    model_free_texts.append(str(v[fk]))
    # P1-06: Also scan model summary_bullets & catalyst_notes so L1-L5 / stock codes never leak into review_audit.json!
    for b in (review_result.get("summary_bullets") or []):
        if isinstance(b, str):
            model_free_texts.append(b)
    for cn in (review_result.get("catalyst_notes") or []):
        if isinstance(cn, Mapping):
            for fk in ("impact_mechanism", "counterargument", "verification_node"):
                if isinstance(cn.get(fk), str):
                    model_free_texts.append(str(cn[fk]))

    d1 = check_no_fabricated_citation(
        quick_summary=quick_summary,
        standard_brief=standard_brief,
        verification_appendix=verification_appendix,
        citation_map=citation_map,
        evidence_registry=ev_reg,
    )
    d2 = check_no_citation_mismatch(
        snapshot=snapshot,
        approved_claims=approved_claims,
        quick_summary=quick_summary,
        standard_brief=standard_brief,
        verification_appendix=verification_appendix,
        expected_snapshot_id=expected_sid,
        expected_snapshot_digest=expected_dig,
    )
    d3 = check_no_time_travel(snapshot=snapshot, approved_claims=approved_claims)
    # P1-04: Always union citation_map values into Defense 4 display check so standalone guard catches denied refs in citation_map!
    all_displayed_refs = sorted({str(r) for r in displayed_evidence_refs} | {str(r) for r in citation_map.values()})
    d4 = check_no_4d_permission_confusion(
        evidence_registry=ev_reg,
        displayed_evidence_refs=all_displayed_refs,
        outbound_evidence_refs=outbound_refs,
        permission_policy=permission_policy,
    )
    d5 = check_no_sensitive_leak_or_entity_misblock(
        quick_summary=quick_summary,
        standard_brief=standard_brief,
        verification_appendix=verification_appendix,
        active_secrets=active_secrets,
        allowed_slot_stock_codes=allowed_slot_stock_codes,
        verified_security_master=verified_security_master,
        forbidden_display_snippets=forbidden_display_snippets,
        model_free_texts=model_free_texts,
    )

    all_errors = d1 + d2 + d3 + d4 + d5
    report = {
        "passed": len(all_errors) == 0,
        "snapshot_id": expected_sid,
        "snapshot_digest": expected_dig,
        "defenses": {
            "no_fabricated_citation": {"passed": len(d1) == 0, "errors": d1},
            "no_citation_mismatch": {"passed": len(d2) == 0, "errors": d2},
            "no_time_travel": {"passed": len(d3) == 0, "errors": d3},
            "no_4d_permission_confusion": {"passed": len(d4) == 0, "errors": d4},
            "no_sensitive_leak_or_entity_misblock": {"passed": len(d5) == 0, "errors": d5},
        },
        "error_count": len(all_errors),
        "errors": all_errors,
    }
    if all_errors:
        raise Invalid(f"v4_brief_guard_failed:{all_errors[0]}")
    return report
