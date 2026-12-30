"""IQES V1.0 strict read-only V4 artifact loader, integrity verifier & MQ02 denominator conservation engine."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .v3_transport import normalize_utc_key
from .v4_brief import verify_review_result_digest
from .v4_contracts import load_v4_contract, v4_contract_fingerprint
from .v4_iqes_contracts import EXPECTED_PUBLISHED_ARTIFACTS
from .v4_iqes_integrity import assert_no_symlink_or_junction_ancestors
from .v4_iqes_store import V4IQESStore, normalize_iso_trade_date
from .v4_iqes_types import loads_strict_json, sha256_bytes, sha256_canonical_json
from .v4_snapshot import recompute_snapshot_identity


def _deep_freeze(obj: Any) -> Any:
    """P1-04: Recursively freeze dicts/lists into immutable MappingProxyType/tuple to block post-load mutation."""
    if isinstance(obj, Mapping):
        return MappingProxyType({str(k): _deep_freeze(v) for k, v in obj.items()})
    if isinstance(obj, list):
        return tuple(_deep_freeze(x) for x in obj)
    return obj


def thaw_frozen_mapping(obj: Any) -> Any:
    """Return a detached mutable deep copy of a frozen MappingProxyType/tuple tree (never mutates original)."""
    if isinstance(obj, Mapping):
        return {str(k): thaw_frozen_mapping(v) for k, v in obj.items()}
    if isinstance(obj, (tuple, list)):
        return [thaw_frozen_mapping(x) for x in obj]
    return obj


ALLOWED_CANDIDATE_DECISIONS: frozenset[str] = frozenset(
    {
        "selected_radar",
        "radar_same_subject_deduped",
        "radar_truncated_top_n",
        "today_or_past_event",
        "long_term_calendar",
        "unverified_queue",
        "filtered_noise",
        "source_index_only",
        "cancelled",
        "uncertain_date_pending",
    }
)


@dataclass(frozen=True, slots=True)
class FrozenRunBundle:
    run_dir: Path
    run_id: str
    trade_date: str
    as_of_utc: str
    record_kind: str
    replay_tag: str
    eligible_for_forward_stats: bool
    snapshot_id: str
    snapshot_digest: str
    review_digest: str
    eval_digest: str
    v4_contract_fingerprint: str
    manifest: Mapping[str, Any]
    snapshot: Mapping[str, Any]
    review_audit: Mapping[str, Any]
    eval_record: Mapping[str, Any]
    quick_summary_md: str
    standard_brief_md: str
    verification_appendix_md: str
    artifact_hashes: Mapping[str, str]
    artifact_sizes: Mapping[str, int]
    input_root_digest: str


def verify_expectation_benchmark_pre_public_time(
    *,
    benchmark_frozen_at_utc: str,
    event_first_public_at_utc: str,
    cutoff_utc: str,
) -> None:
    """MQ01 / P1-Q02 strict temporal rule: t_benchmark_frozen < t_event_first_public <= t_cutoff!"""
    bm_ts = normalize_utc_key(benchmark_frozen_at_utc)
    pub_ts = normalize_utc_key(event_first_public_at_utc)
    cut_ts = normalize_utc_key(cutoff_utc)
    if pub_ts > cut_ts:
        raise Invalid(f"iqes_mq01_event_published_after_cutoff:{pub_ts}>{cut_ts}")
    if bm_ts >= pub_ts:
        raise Invalid(f"iqes_mq01_post_hoc_expectation_benchmark:{bm_ts}>={pub_ts}")


_EXPECTED_GUARD_DEFENSES: tuple[str, ...] = (
    "no_fabricated_citation",
    "no_citation_mismatch",
    "no_time_travel",
    "no_4d_permission_confusion",
    "no_sensitive_leak_or_entity_misblock",
)


def _req_nonneg_int(mapping: Mapping[str, Any], key: str, *, errors: list[str]) -> int | None:
    if key not in mapping:
        errors.append(f"mq02_missing_required_count:{key}")
        return None
    val = mapping.get(key)
    if type(val) is not int or val < 0:
        errors.append(f"mq02_invalid_nonneg_int:{key}:{val!r}")
        return None
    return val


def verify_denominator_conservation(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """MQ02 strict conservation audit across 31-sector universe & full-denominator event funnel (P1-09 hardened)."""
    errors: list[str] = []
    mkt = snapshot.get("market_analysis")
    if not isinstance(mkt, Mapping):
        raise Invalid("iqes_mq02_denominator_conservation_failed:missing_market_analysis")
    sectors_raw = mkt.get("sectors")
    if not isinstance(sectors_raw, (list, tuple)):
        raise Invalid("iqes_mq02_denominator_conservation_failed:sectors_not_list")
    sectors = sectors_raw
    u_raw = mkt.get("universe_size")
    if type(u_raw) is not int or u_raw != 31:
        errors.append(f"mq02_invalid_universe_size:{u_raw!r}")
    if len(sectors) != 31:
        errors.append(f"mq02_sector_rows_not_31:{len(sectors)}")
    sec_codes: list[str] = []
    for s in sectors:
        if not isinstance(s, Mapping):
            errors.append("mq02_sector_entry_not_mapping")
            continue
        sec_codes.append(str(s.get("sector_code") or ""))
    if len(set(sec_codes)) != len(sec_codes) or any(not sc for sc in sec_codes):
        errors.append("mq02_duplicate_or_empty_sector_code")

    ev = snapshot.get("events_analysis")
    if not isinstance(ev, Mapping):
        raise Invalid("iqes_mq02_denominator_conservation_failed:missing_events_analysis")
    all_cands_raw = ev.get("all_candidates")
    if not isinstance(all_cands_raw, (list, tuple)):
        raise Invalid("iqes_mq02_denominator_conservation_failed:all_candidates_not_list")
    all_cands = all_cands_raw

    reported_total = _req_nonneg_int(ev, "total_evaluated_candidates", errors=errors)
    total_input = _req_nonneg_int(ev, "total_input_events", errors=errors)
    dedup_merged = _req_nonneg_int(ev, "dedup_merged_count", errors=errors)
    if reported_total is not None and reported_total != len(all_cands):
        errors.append(f"mq02_candidate_count_mismatch:reported={reported_total}:actual={len(all_cands)}")
    if total_input is not None and dedup_merged is not None:
        if total_input - dedup_merged != len(all_cands):
            errors.append(f"mq02_input_dedup_conservation_broken:{total_input}-{dedup_merged}!={len(all_cands)}")

    cand_by_id: dict[str, Mapping[str, Any]] = {}
    decision_counts: dict[str, int] = {}
    for c in all_cands:
        if not isinstance(c, Mapping):
            errors.append("mq02_candidate_entry_not_mapping")
            continue
        cid = c.get("event_id")
        if type(cid) is not str or not cid.strip():
            errors.append("mq02_empty_event_id_in_all_candidates")
            continue
        if cid in cand_by_id:
            errors.append(f"mq02_duplicate_event_id_in_all_candidates:{cid}")
            continue
        dec = c.get("decision")
        if type(dec) is not str or dec not in ALLOWED_CANDIDATE_DECISIONS:
            errors.append(f"mq02_unknown_or_missing_candidate_decision:{cid}:{dec!r}")
            continue
        cand_by_id[cid] = c
        decision_counts[dec] = decision_counts.get(dec, 0) + 1

    # Validate each display partition: non-duplicate IDs, membership in all_candidates, BOTH-SIDE decision match & mutual disjointness
    bucket_seen_ids: dict[str, set[str]] = {}
    for bucket_key, required_decision, exact_count_match in (
        ("selected_radar", "selected_radar", True),
        ("today_catalysts", "today_or_past_event", False),
        ("long_term_calendar", "long_term_calendar", True),
    ):
        raw_items = ev.get(bucket_key)
        if not isinstance(raw_items, (list, tuple)):
            errors.append(f"mq02_bucket_not_list:{bucket_key}")
            continue
        seen_in_bucket: set[str] = set()
        for item in raw_items:
            if not isinstance(item, Mapping):
                errors.append(f"mq02_bucket_item_not_mapping:{bucket_key}")
                continue
            eid = item.get("event_id")
            if type(eid) is not str or not eid.strip():
                errors.append(f"mq02_bucket_item_empty_id:{bucket_key}")
                continue
            if eid in seen_in_bucket:
                errors.append(f"mq02_duplicate_item_in_display_bucket:{bucket_key}:{eid}")
                continue
            seen_in_bucket.add(eid)
            cand = cand_by_id.get(eid)
            if cand is None:
                errors.append(f"mq02_displayed_item_missing_from_all_candidates:{bucket_key}:{eid}")
                continue
            cand_dec = cand.get("decision")
            item_dec = item.get("decision")
            if cand_dec != required_decision or item_dec != required_decision:
                errors.append(
                    f"mq02_display_bucket_decision_mismatch:{bucket_key}:{eid}:cand={cand_dec!r}:item={item_dec!r}:expected={required_decision}"
                )
            if bucket_key == "today_catalysts":
                if cand.get("is_today_material_event") is not True or item.get("is_today_material_event") is not True:
                    errors.append(f"mq02_today_catalyst_not_material_today_event:{eid}")
        if exact_count_match and len(seen_in_bucket) != decision_counts.get(required_decision, 0):
            errors.append(
                f"mq02_bucket_count_mismatch:{bucket_key}:bucket={len(seen_in_bucket)}:decision_count={decision_counts.get(required_decision, 0)}"
            )
        bucket_seen_ids[bucket_key] = seen_in_bucket

    # Mutually disjoint display buckets
    b_radar = bucket_seen_ids.get("selected_radar", set())
    b_today = bucket_seen_ids.get("today_catalysts", set())
    b_long = bucket_seen_ids.get("long_term_calendar", set())
    if (b_radar & b_today) or (b_radar & b_long) or (b_today & b_long):
        errors.append("mq02_overlapping_display_buckets")

    # Verify required partition counts match actual decision counts in all_candidates
    for field_name, dec_key in (
        ("unverified_queue_count", "unverified_queue"),
        ("filtered_noise_count", "filtered_noise"),
        ("no_a_share_transmission_count", "source_index_only"),
    ):
        rep_cnt = _req_nonneg_int(ev, field_name, errors=errors)
        if rep_cnt is not None and rep_cnt != decision_counts.get(dec_key, 0):
            errors.append(
                f"mq02_partition_count_mismatch:{field_name}:reported={rep_cnt}:actual={decision_counts.get(dec_key, 0)}"
            )

    if errors:
        raise Invalid(f"iqes_mq02_denominator_conservation_failed:{errors[0]}")

    return {
        "verified": True,
        "sector_count": len(sectors),
        "total_evaluated_candidates": len(all_cands),
        "decision_counts": decision_counts,
        "population_digest": sha256_canonical_json(
            {
                "sector_codes": sorted(sec_codes),
                "candidate_ids": sorted(cand_by_id.keys()),
                "decision_counts": decision_counts,
            }
        ),
    }


def load_verified_v4_run_bundle(
    run_dir: str | Path,
    *,
    expected_v4_contract_fingerprint: str | None = None,
    require_forward_eligible: bool = False,
) -> FrozenRunBundle:
    """Strictly read-only loader verifying publish_manifest.json, all 6 artifacts' SHA-256, digests, guard & PIT rules."""
    rdir = Path(run_dir)
    assert_no_symlink_or_junction_ancestors(rdir)
    if not rdir.is_dir():
        raise Invalid(f"iqes_run_dir_not_found:{rdir}")

    manifest_path = rdir / "publish_manifest.json"
    if not manifest_path.is_file():
        raise Invalid(f"iqes_publish_manifest_missing:{rdir}")
    assert_no_symlink_or_junction_ancestors(manifest_path, stop_at=rdir)
    manifest = loads_strict_json(manifest_path.read_bytes())
    if not isinstance(manifest, dict):
        raise Invalid("iqes_publish_manifest_not_object")
    if manifest.get("status") != "COMMITTED":
        raise Invalid(f"iqes_publish_manifest_not_committed:{manifest.get('status')}")

    claimed_hashes = manifest.get("artifacts_sha256")
    if not isinstance(claimed_hashes, Mapping):
        raise Invalid("iqes_publish_manifest_missing_artifacts_sha256")
    for req_name in EXPECTED_PUBLISHED_ARTIFACTS:
        if req_name not in claimed_hashes:
            raise Invalid(f"iqes_publish_manifest_missing_artifact_entry:{req_name}")

    raw_bytes_map: dict[str, bytes] = {}
    actual_hashes: dict[str, str] = {}
    actual_sizes: dict[str, int] = {}
    for fname in EXPECTED_PUBLISHED_ARTIFACTS:
        fpath = rdir / fname
        if not fpath.is_file():
            raise Invalid(f"iqes_published_artifact_missing:{fname}")
        assert_no_symlink_or_junction_ancestors(fpath, stop_at=rdir)
        b = fpath.read_bytes()
        h = sha256_bytes(b)
        if h != str(claimed_hashes[fname]):
            raise Invalid(f"iqes_artifact_sha256_tampered:{fname}")
        raw_bytes_map[fname] = b
        actual_hashes[fname] = h
        actual_sizes[fname] = len(b)

    snapshot = loads_strict_json(raw_bytes_map["snapshot.json"])
    review_audit = loads_strict_json(raw_bytes_map["review_audit.json"])
    eval_record = loads_strict_json(raw_bytes_map["eval.json"])
    quick_md = raw_bytes_map["quick_summary.md"].decode("utf-8")
    standard_md = raw_bytes_map["standard_brief.md"].decode("utf-8")
    appendix_md = raw_bytes_map["verification_appendix.md"].decode("utf-8")

    if not isinstance(snapshot, dict) or not isinstance(review_audit, dict) or not isinstance(eval_record, dict):
        raise Invalid("iqes_published_json_artifacts_malformed")

    # 1. Cryptographically verify snapshot_id & snapshot_digest
    recomp_sid, recomp_sdig = recompute_snapshot_identity(snapshot)
    if str(snapshot.get("snapshot_id") or "") != recomp_sid or str(snapshot.get("snapshot_digest") or "") != recomp_sdig:
        raise Invalid("iqes_snapshot_identity_tampered")

    # 2. Cryptographically verify review_result digest & guard_report internal 5-defense consistency (P1-06)
    review_res = review_audit.get("review_result")
    guard_rep = review_audit.get("guard_report")
    if not isinstance(review_res, dict) or not isinstance(guard_rep, dict):
        raise Invalid("iqes_review_audit_missing_sections")
    verify_review_result_digest(review_res)
    if guard_rep.get("passed") is not True:
        raise Invalid("iqes_guard_report_not_passed")
    if type(guard_rep.get("error_count")) is not int or guard_rep.get("error_count") != 0 or guard_rep.get("errors") != []:
        raise Invalid("iqes_guard_report_internal_inconsistency:top_level_errors")
    g_defenses = guard_rep.get("defenses")
    if not isinstance(g_defenses, Mapping) or set(g_defenses.keys()) != set(_EXPECTED_GUARD_DEFENSES):
        raise Invalid("iqes_guard_report_internal_inconsistency:defenses_keys")
    for dname in _EXPECTED_GUARD_DEFENSES:
        dobj = g_defenses.get(dname)
        if not isinstance(dobj, Mapping) or dobj.get("passed") is not True or dobj.get("errors") != []:
            raise Invalid(f"iqes_guard_report_internal_inconsistency:defense_failed:{dname}")

    # 3. Cryptographically verify eval_digest
    claimed_eval_dig = str(eval_record.get("eval_digest") or "")
    eval_body = {k: v for k, v in eval_record.items() if k != "eval_digest"}
    if digest(eval_body) != claimed_eval_dig:
        raise Invalid("iqes_eval_digest_tampered")

    # 4. Cross-file identity, strict typing, Layer 1 isolation & guard_passed alignment (P1-06)
    run_id = str(manifest.get("run_id") or "")
    trade_date = normalize_iso_trade_date(manifest.get("trade_date"))
    as_of_utc = normalize_utc_key(str(manifest.get("as_of_utc") or ""))
    record_kind = str(manifest.get("record_kind") or "")
    if "layer_id" in snapshot and snapshot.get("layer_id") != "intelligence_core":
        raise Invalid(f"iqes_non_layer1_snapshot_forbidden:{snapshot.get('layer_id')}")
    if review_res.get("layer_id") != "intelligence_core":
        raise Invalid(f"iqes_non_layer1_review_forbidden:{review_res.get('layer_id')}")
    if eval_record.get("layer_id") != "intelligence_core":
        raise Invalid(f"iqes_non_layer1_eval_forbidden:{eval_record.get('layer_id')}")
    if "layer_id" in manifest and manifest.get("layer_id") != "intelligence_core":
        raise Invalid(f"iqes_non_layer1_manifest_forbidden:{manifest.get('layer_id')}")
    if eval_record.get("guard_passed") is not True:
        raise Invalid("iqes_eval_record_guard_not_passed")
    if type(eval_record.get("degraded")) is not bool or type(review_res.get("degraded")) is not bool:
        raise Invalid("iqes_cross_artifact_invalid_degraded_type")
    if type(eval_record.get("llm_posts_used")) is not int or type(review_res.get("llm_posts_used")) is not int:
        raise Invalid("iqes_cross_artifact_invalid_llm_posts_type")
    if eval_record["llm_posts_used"] not in (0, 1, 2) or review_res["llm_posts_used"] not in (0, 1, 2):
        raise Invalid(f"iqes_cross_artifact_llm_posts_out_of_range:{eval_record['llm_posts_used']}")
    if type(eval_record.get("total_evaluated_candidates")) is not int or type(eval_record.get("selected_radar_count")) is not int:
        raise Invalid("iqes_cross_artifact_invalid_candidate_count_type")
    if type(snapshot.get("eligible_for_forward_stats")) is not bool:
        raise Invalid("iqes_snapshot_invalid_forward_eligible_type")
    if (
        str(manifest.get("snapshot_id") or "") != recomp_sid
        or str(manifest.get("snapshot_digest") or "") != recomp_sdig
        or normalize_iso_trade_date(snapshot.get("trade_date")) != trade_date
        or normalize_utc_key(str(snapshot.get("as_of_utc") or "")) != as_of_utc
        or str(snapshot.get("record_kind") or "") != record_kind
        or str(review_res.get("run_id") or "") != run_id
        or normalize_iso_trade_date(review_res.get("trade_date")) != trade_date
        or normalize_utc_key(str(review_res.get("as_of_utc") or "")) != as_of_utc
        or str(review_res.get("record_kind") or "") != record_kind
        or str(review_res.get("snapshot_id") or "") != recomp_sid
        or str(review_res.get("snapshot_digest") or "") != recomp_sdig
        or str(eval_record.get("run_id") or "") != run_id
        or normalize_iso_trade_date(eval_record.get("trade_date")) != trade_date
        or normalize_utc_key(str(eval_record.get("as_of_utc") or "")) != as_of_utc
        or str(eval_record.get("record_kind") or "") != record_kind
        or str(eval_record.get("snapshot_id") or "") != recomp_sid
        or str(eval_record.get("snapshot_digest") or "") != recomp_sdig
        or str(eval_record.get("review_digest") or "") != str(review_res.get("review_digest") or "")
        or eval_record["degraded"] != review_res["degraded"]
        or eval_record["llm_posts_used"] != review_res["llm_posts_used"]
        or str(guard_rep.get("snapshot_id") or "") != recomp_sid
        or str(guard_rep.get("snapshot_digest") or "") != recomp_sdig
    ):
        raise Invalid("iqes_cross_artifact_identity_mismatch")

    # 5. Verify V4 contract fingerprint alignment
    snap_fp = str(snapshot.get("v4_contract_fingerprint") or "")
    exp_fp = expected_v4_contract_fingerprint or v4_contract_fingerprint(v4_contract=load_v4_contract())
    if snap_fp != exp_fp:
        raise Invalid(f"iqes_v4_contract_fingerprint_mismatch:got={snap_fp}:expected={exp_fp}")

    # 6. MQ01 temporal check on all evidence_registry entries (P1-05: top-level snapshot constrains backfill exemption!)
    replay_tag = str(snapshot.get("replay_tag") or "")
    elig_fwd = snapshot["eligible_for_forward_stats"]
    is_bf_snap = replay_tag == "backfill_assisted_replay"
    ev_reg = snapshot.get("evidence_registry")
    if not isinstance(ev_reg, Mapping):
        raise Invalid("iqes_mq01_evidence_registry_not_mapping")
    for ref, meta in ev_reg.items():
        if not isinstance(meta, Mapping):
            raise Invalid(f"iqes_mq01_malformed_evidence_entry:{ref}")
        pub_raw = meta.get("published_at_utc")
        rec_raw = meta.get("received_at_utc")
        if type(pub_raw) is not str or not pub_raw.strip() or type(rec_raw) is not str or not rec_raw.strip():
            raise Invalid(f"iqes_mq01_missing_evidence_timestamps:{ref}")
        pub_u = normalize_utc_key(pub_raw)
        rec_u = normalize_utc_key(rec_raw)

        entry_claims_backfill = bool(
            meta.get("backfill_assisted") is True or meta.get("replay_tag") == "backfill_assisted_replay"
        )
        if entry_claims_backfill and (not is_bf_snap or elig_fwd or require_forward_eligible):
            raise Invalid(f"iqes_mq01_backfill_evidence_forbidden_in_point_in_time_snapshot:{ref}")

        is_allowed_bf_mkt = bool(
            is_bf_snap
            and not elig_fwd
            and not require_forward_eligible
            and meta.get("evidence_kind") == "market"
            and meta.get("backfill_assisted") is True
        )
        is_impl_pub = bool(is_allowed_bf_mkt and meta.get("has_explicit_published_at") is False)
        if pub_u > as_of_utc and not is_impl_pub:
            raise Invalid(f"iqes_mq01_evidence_published_after_cutoff:{ref}")
        if rec_u > as_of_utc and not is_allowed_bf_mkt:
            raise Invalid(f"iqes_mq01_evidence_received_after_cutoff:{ref}")

    # 7. MQ02 denominator conservation check & strict integer alignment with eval.json counts
    denom_res = verify_denominator_conservation(snapshot)
    ev_an = snapshot.get("events_analysis") or {}
    if eval_record["total_evaluated_candidates"] != denom_res["total_evaluated_candidates"]:
        raise Invalid("iqes_cross_artifact_candidate_count_mismatch")
    if eval_record["selected_radar_count"] != len(ev_an.get("selected_radar") or []):
        raise Invalid("iqes_cross_artifact_radar_count_mismatch")

    if require_forward_eligible:
        if record_kind != "formal" or replay_tag != "point_in_time" or not elig_fwd:
            raise Invalid(
                f"iqes_run_not_forward_eligible:record_kind={record_kind}:replay_tag={replay_tag}:eligible={elig_fwd}"
            )

    root_digest = sha256_canonical_json(
        {
            "run_id": run_id,
            "trade_date": trade_date,
            "as_of_utc": as_of_utc,
            "record_kind": record_kind,
            "replay_tag": replay_tag,
            "eligible_for_forward_stats": elig_fwd,
            "v4_contract_fingerprint": snap_fp,
            "snapshot_id": recomp_sid,
            "snapshot_digest": recomp_sdig,
            "review_digest": str(review_res["review_digest"]),
            "eval_digest": claimed_eval_dig,
            "artifacts_sha256": actual_hashes,
        }
    )

    return FrozenRunBundle(
        run_dir=rdir.resolve(),
        run_id=run_id,
        trade_date=trade_date,
        as_of_utc=as_of_utc,
        record_kind=record_kind,
        replay_tag=replay_tag,
        eligible_for_forward_stats=elig_fwd,
        snapshot_id=recomp_sid,
        snapshot_digest=recomp_sdig,
        review_digest=str(review_res["review_digest"]),
        eval_digest=claimed_eval_dig,
        v4_contract_fingerprint=snap_fp,
        manifest=_deep_freeze(manifest),
        snapshot=_deep_freeze(snapshot),
        review_audit=_deep_freeze(review_audit),
        eval_record=_deep_freeze(eval_record),
        quick_summary_md=quick_md,
        standard_brief_md=standard_md,
        verification_appendix_md=appendix_md,
        artifact_hashes=_deep_freeze(actual_hashes),
        artifact_sizes=_deep_freeze(actual_sizes),
        input_root_digest=root_digest,
    )


def ingest_verified_run_bundle_into_iqes(
    *,
    store: V4IQESStore,
    bundle: FrozenRunBundle,
    eval_run_id: str,
    run_kind: str,
    corpus_split: str,
    created_at_utc: str,
    actor: str = "iqes_observer",
    config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Atomically register a verified V4 published run + all 6 immutable artifact hashes in one transaction (R4-P1-01)."""
    # R4-P1-01: Re-verify directly from original on-disk publish_manifest.json + all 6 published files so NO in-memory
    # field replacement or recomputed root_digest can alter trade_date, as_of_utc, eligibility, markdown, or artifact hashes!
    needs_forward = run_kind in ("formal_audit", "prospective_eval") or corpus_split == "prospective"
    fresh = load_verified_v4_run_bundle(
        bundle.run_dir,
        expected_v4_contract_fingerprint=None,
        require_forward_eligible=False,
    )
    if (
        bundle.run_id != fresh.run_id
        or bundle.trade_date != fresh.trade_date
        or normalize_utc_key(bundle.as_of_utc) != fresh.as_of_utc
        or bundle.record_kind != fresh.record_kind
        or bundle.replay_tag != fresh.replay_tag
        or bundle.eligible_for_forward_stats is not fresh.eligible_for_forward_stats
        or bundle.snapshot_id != fresh.snapshot_id
        or bundle.snapshot_digest != fresh.snapshot_digest
        or bundle.review_digest != fresh.review_digest
        or bundle.eval_digest != fresh.eval_digest
        or bundle.v4_contract_fingerprint != fresh.v4_contract_fingerprint
        or dict(bundle.artifact_hashes) != dict(fresh.artifact_hashes)
        or dict(bundle.artifact_sizes) != dict(fresh.artifact_sizes)
        or bundle.quick_summary_md != fresh.quick_summary_md
        or bundle.standard_brief_md != fresh.standard_brief_md
        or bundle.verification_appendix_md != fresh.verification_appendix_md
        or bundle.input_root_digest != fresh.input_root_digest
    ):
        raise Invalid("iqes_bundle_field_mismatch_differs_from_verified_published_run_dir")
    if needs_forward and (
        fresh.record_kind != "formal"
        or fresh.replay_tag != "point_in_time"
        or not fresh.eligible_for_forward_stats
    ):
        raise Invalid(
            f"iqes_run_not_forward_eligible:record_kind={fresh.record_kind}:replay_tag={fresh.replay_tag}:eligible={fresh.eligible_for_forward_stats}"
        )

    artifacts_payload: list[dict[str, Any]] = []
    for fname in EXPECTED_PUBLISHED_ARTIFACTS:
        art_id = f"art_{sha256_canonical_json({'eval_run_id': eval_run_id, 'file': fname, 'sha': fresh.artifact_hashes[fname]})[:24]}"
        artifacts_payload.append(
            {
                "artifact_id": art_id,
                "artifact_role": fname.replace(".", "_"),
                "relative_name": fname,
                "byte_size": fresh.artifact_sizes[fname],
                "content_sha256": fresh.artifact_hashes[fname],
                "source_published_at_utc": fresh.as_of_utc,
                "source_received_at_utc": fresh.as_of_utc,
                "license_summary": {"layer_id": "intelligence_core", "readonly_verified": True},
                "created_at_utc": created_at_utc,
            }
        )
    reg = store.register_eval_run_with_artifacts(
        eval_run_id=eval_run_id,
        v4_contract_fingerprint=fresh.v4_contract_fingerprint,
        run_kind=run_kind,
        corpus_split=corpus_split,
        source_record_kind=fresh.record_kind,
        source_replay_tag=fresh.replay_tag,
        eligible_for_forward_stats=fresh.eligible_for_forward_stats,
        source_run_id=fresh.run_id,
        trade_date=fresh.trade_date,
        as_of_utc=fresh.as_of_utc,
        config=dict(config or {"source_run_dir": str(fresh.run_dir)}),
        input_root_digest=fresh.input_root_digest,
        artifacts=artifacts_payload,
        created_at_utc=created_at_utc,
        actor=actor,
    )
    return {
        "eval_run_id": eval_run_id,
        "input_root_digest": fresh.input_root_digest,
        "artifacts_registered": len(artifacts_payload),
        "seal": reg["seal"],
        "artifact_seals": reg["artifact_seals"],
    }
