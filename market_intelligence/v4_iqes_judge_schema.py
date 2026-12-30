"""IQES V1.0 JudgePacket / Verdict Draft 2020-12 JSON Schema, exact span validator & rejection-preserving audit store."""

from __future__ import annotations

import re
import sqlite3
from typing import Any, Mapping, Sequence

from .models import Invalid
from .v3_transport import advisory_file_lock, normalize_utc_key
from .v4_iqes_store import V4IQESStore
from .v4_iqes_types import (
    IQSpan,
    canonical_json_str,
    sha256_canonical_json,
    validate_unicode_span,
)

TASK_ID_RE = re.compile(r"^TASK_[A-Z0-9_]{4,32}$")
DOC_ID_RE = re.compile(r"^(LEFT|RIGHT|TARGET|EV_[A-Z0-9_]{1,16})$")

ALLOWED_JUDGE_DIMENSIONS: frozenset[str] = frozenset(
    {
        "materiality",
        "information_delta",
        "factual_support",
        "causal_rigor",
        "counterevidence",
        "invalidation",
        "prose_fidelity",
        "reading_utility",
    }
)
ALLOWED_JUDGE_MODES: frozenset[str] = frozenset({"absolute", "pairwise"})
ALLOWED_ABSOLUTE_SCORES: frozenset[int] = frozenset({0, 1, 2, 3, 4})
ALLOWED_PAIRWISE_DECISIONS: frozenset[str] = frozenset({"LEFT", "RIGHT", "TIE"})
ALLOWED_SPECIAL_DECISIONS: frozenset[str] = frozenset({"ABSTAIN", "NA"})
ALLOWED_REASON_CODES: frozenset[str] = frozenset(
    {
        "SUPPORTED",
        "CONTRADICTED",
        "INCOMPLETE",
        "UNSUPPORTED_CAUSALITY",
        "MISSING_BENCHMARK",
        "MATERIAL_OMISSION",
        "PROCEDURAL_NOISE",
        "DUPLICATE",
        "BOILERPLATE",
        "SPECIFIC_INVALIDATION",
        "VAGUE_INVALIDATION",
        "COUNTEREVIDENCE_PRESENT",
        "COUNTEREVIDENCE_MISSING",
        "READING_BURDEN",
        "INSUFFICIENT_EVIDENCE",
        "NOT_APPLICABLE",
    }
)
ALLOWED_SPAN_RELATIONS: frozenset[str] = frozenset({"CLAIM", "SUPPORT", "CONTRADICTION", "CONTEXT"})

# Formal JSON Schema Draft 2020-12 definition (bound to contracts/v4_iqes_judges.toml)
IQES_JUDGE_VERDICT_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "urn:iqes:judge-verdict:v1",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "schema_version",
        "task_id",
        "dimension",
        "mode",
        "decision",
        "reason_codes",
        "spans",
    ],
    "properties": {
        "schema_version": {"const": "iqes.verdict.v1"},
        "task_id": {"type": "string", "pattern": "^TASK_[A-Z0-9_]{4,32}$"},
        "dimension": {"enum": sorted(ALLOWED_JUDGE_DIMENSIONS)},
        "mode": {"enum": ["absolute", "pairwise"]},
        "decision": {"enum": [0, 1, 2, 3, 4, "LEFT", "RIGHT", "TIE", "ABSTAIN", "NA"]},
        "reason_codes": {
            "type": "array",
            "minItems": 1,
            "maxItems": 8,
            "uniqueItems": True,
            "items": {"enum": sorted(ALLOWED_REASON_CODES)},
        },
        "spans": {
            "type": "array",
            "maxItems": 12,
            "uniqueItems": True,
            "items": {"$ref": "#/$defs/span"},
        },
    },
    "$defs": {
        "span": {
            "type": "object",
            "additionalProperties": False,
            "required": ["doc_id", "start", "end", "quote", "relation"],
            "properties": {
                "doc_id": {"type": "string", "pattern": "^(LEFT|RIGHT|TARGET|EV_[A-Z0-9_]{1,16})$"},
                "start": {"type": "integer", "minimum": 0},
                "end": {"type": "integer", "minimum": 1},
                "quote": {"type": "string", "minLength": 1, "maxLength": 240},
                "relation": {"enum": sorted(ALLOWED_SPAN_RELATIONS)},
            },
        }
    },
}

_REQUIRED_VERDICT_KEYS = frozenset(IQES_JUDGE_VERDICT_JSON_SCHEMA["required"])
_REQUIRED_SPAN_KEYS = frozenset({"doc_id", "start", "end", "quote", "relation"})
_MISSING_SUBMISSION_PLACEHOLDER = "【当日未按截止时间提交交付内容】"


def _sanitize_utf8_text(text: str) -> str:
    """Replace any lone Unicode surrogates so SQLite UTF-8 persistence NEVER fails with UnicodeEncodeError (P1-15)."""
    return text.encode("utf-8", errors="backslashreplace").decode("utf-8")


def _assert_valid_utf8_tree(obj: Any) -> None:
    """Reject lone Unicode surrogates anywhere in a verdict receipt cleanly as Invalid."""
    if type(obj) is str:
        try:
            obj.encode("utf-8")
        except UnicodeEncodeError:
            raise Invalid("iqes_mq08_invalid_utf8_surrogate_codepoint") from None
    elif isinstance(obj, Mapping):
        for k, v in obj.items():
            _assert_valid_utf8_tree(k)
            _assert_valid_utf8_tree(v)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            _assert_valid_utf8_tree(item)


def validate_judge_packet(packet: Mapping[str, Any]) -> dict[str, str]:
    """Validate a sealed anonymous JudgePacket enforcing strict candidate-doc vs EV_* evidence separation (P1-13)."""
    if not isinstance(packet, Mapping):
        raise Invalid("iqes_judge_packet_not_object")
    if packet.get("schema_version") != "iqes.packet.v1":
        raise Invalid(f"iqes_judge_packet_schema_version_invalid:{packet.get('schema_version')}")
    tid = packet.get("task_id")
    if type(tid) is not str or not TASK_ID_RE.match(tid):
        raise Invalid(f"iqes_judge_packet_invalid_task_id:{tid}")
    mode = packet.get("mode")
    if type(mode) is not str or mode not in ALLOWED_JUDGE_MODES:
        raise Invalid(f"iqes_judge_packet_invalid_mode:{mode!r}")
    dim = packet.get("dimension")
    if type(dim) is not str or dim not in ALLOWED_JUDGE_DIMENSIONS:
        raise Invalid(f"iqes_judge_packet_invalid_dimension:{dim!r}")

    expected_cand_ids = frozenset({"LEFT", "RIGHT"}) if mode == "pairwise" else frozenset({"TARGET"})
    docs: dict[str, str] = {}
    cand_doc_ids: set[str] = set()
    raw_docs = packet.get("documents")
    if not isinstance(raw_docs, list) or not raw_docs:
        raise Invalid("iqes_judge_packet_missing_documents")
    for item in raw_docs:
        if not isinstance(item, Mapping):
            raise Invalid("iqes_judge_packet_doc_not_object")
        did = item.get("doc_id")
        txt = item.get("text")
        # P1-13: `documents` may ONLY contain candidate doc_ids (TARGET or LEFT/RIGHT), NEVER EV_* evidence!
        if type(did) is not str or did not in expected_cand_ids or did in docs:
            raise Invalid(f"iqes_judge_packet_invalid_document_role_or_dup:{did}")
        if type(txt) is not str:
            raise Invalid(f"iqes_judge_packet_doc_text_not_str:{did}")
        _assert_valid_utf8_tree(txt)
        docs[did] = txt
        cand_doc_ids.add(did)

    if cand_doc_ids != expected_cand_ids:
        raise Invalid(
            f"iqes_judge_packet_candidate_docs_mismatch:got={sorted(cand_doc_ids)}:expected={sorted(expected_cand_ids)}"
        )

    raw_ev = packet.get("evidence")
    if raw_ev is not None and not isinstance(raw_ev, list):
        raise Invalid("iqes_judge_packet_evidence_not_list")
    for ev_item in (raw_ev or []):
        if not isinstance(ev_item, Mapping):
            raise Invalid("iqes_judge_packet_evidence_not_object")
        eid = ev_item.get("evidence_id")
        etxt = ev_item.get("text")
        if type(eid) is not str or not eid.startswith("EV_") or not DOC_ID_RE.match(eid) or eid in docs:
            raise Invalid(f"iqes_judge_packet_invalid_or_dup_evidence_id:{eid}")
        if type(etxt) is not str:
            raise Invalid(f"iqes_judge_packet_evidence_text_not_str:{eid}")
        _assert_valid_utf8_tree(etxt)
        docs[eid] = etxt

    return docs


def validate_judge_verdict_receipt(
    receipt: Mapping[str, Any],
    *,
    sealed_packet: Mapping[str, Any],
    missing_side_doc_ids: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Enforce Draft 2020-12 structural schema + all MQ08 business & exact Unicode span invariants."""
    docs = validate_judge_packet(sealed_packet)
    if not isinstance(receipt, Mapping):
        raise Invalid("iqes_mq08_receipt_not_object")
    _assert_valid_utf8_tree(receipt)
    r_keys = frozenset(receipt.keys())
    if r_keys != _REQUIRED_VERDICT_KEYS:
        raise Invalid(f"iqes_mq08_receipt_keys_mismatch:extra={sorted(r_keys - _REQUIRED_VERDICT_KEYS)}:missing={sorted(_REQUIRED_VERDICT_KEYS - r_keys)}")
    if receipt.get("schema_version") != "iqes.verdict.v1":
        raise Invalid(f"iqes_mq08_invalid_schema_version:{receipt.get('schema_version')}")

    tid = receipt.get("task_id")
    if tid != sealed_packet["task_id"]:
        raise Invalid(f"iqes_mq08_task_id_mismatch:got={tid}:expected={sealed_packet['task_id']}")
    dim = receipt.get("dimension")
    if dim != sealed_packet["dimension"]:
        raise Invalid(f"iqes_mq08_dimension_mismatch:got={dim}:expected={sealed_packet['dimension']}")
    mode = receipt.get("mode")
    if mode != sealed_packet["mode"]:
        raise Invalid(f"iqes_mq08_mode_mismatch:got={mode}:expected={sealed_packet['mode']}")

    decision = receipt.get("decision")
    if type(decision) is bool:
        raise Invalid("iqes_mq08_bool_decision_forbidden")
    if type(decision) not in (int, str):
        raise Invalid(f"iqes_mq08_invalid_decision_type:{type(decision).__name__}")
    if mode == "absolute":
        if not (
            (type(decision) is int and decision in ALLOWED_ABSOLUTE_SCORES)
            or (type(decision) is str and decision in ALLOWED_SPECIAL_DECISIONS)
        ):
            raise Invalid(f"iqes_mq08_invalid_absolute_decision:{decision!r}")
    else:
        if not (type(decision) is str and (decision in ALLOWED_PAIRWISE_DECISIONS or decision in ALLOWED_SPECIAL_DECISIONS)):
            raise Invalid(f"iqes_mq08_invalid_pairwise_decision:{decision!r}")

    reason_codes = receipt.get("reason_codes")
    if not isinstance(reason_codes, list) or not (1 <= len(reason_codes) <= 8):
        raise Invalid("iqes_mq08_invalid_reason_codes_count")
    for rc in reason_codes:
        if type(rc) is not str or rc not in ALLOWED_REASON_CODES:
            raise Invalid("iqes_mq08_unknown_reason_code")
    if len(set(reason_codes)) != len(reason_codes):
        raise Invalid("iqes_mq08_duplicate_reason_code")

    raw_spans = receipt.get("spans")
    if not isinstance(raw_spans, list):
        raise Invalid("iqes_mq08_spans_not_list")
    is_special = type(decision) is str and decision in ALLOWED_SPECIAL_DECISIONS
    if is_special:
        if len(raw_spans) != 0:
            raise Invalid("iqes_mq08_abstain_or_na_must_have_zero_spans")
        # R4-P2-01: Special ABSTAIN / NA verdicts CANNOT carry substantive SUPPORTED/CONTRADICTED reason codes!
        expected_special_rc = ["INSUFFICIENT_EVIDENCE"] if decision == "ABSTAIN" else ["NOT_APPLICABLE"]
        if list(reason_codes) != expected_special_rc:
            raise Invalid(f"iqes_mq08_special_decision_invalid_reason_codes:decision={decision}:got={reason_codes}")
    else:
        if not (1 <= len(raw_spans) <= 12):
            raise Invalid(f"iqes_mq08_substantive_decision_requires_1_to_12_spans:got={len(raw_spans)}")

    validated_spans: list[IQSpan] = []
    seen_span_keys: set[tuple[str, int, int, str, str]] = set()
    claim_positions: set[tuple[str, int, int]] = set()
    support_positions: set[tuple[str, int, int]] = set()
    contra_positions: set[tuple[str, int, int]] = set()
    for raw_sp in raw_spans:
        if not isinstance(raw_sp, Mapping) or frozenset(raw_sp.keys()) != _REQUIRED_SPAN_KEYS:
            raise Invalid("iqes_mq08_span_keys_mismatch")
        sp = validate_unicode_span(raw_sp, docs, max_quote_chars=240, allowed_relations=ALLOWED_SPAN_RELATIONS)
        skey = (sp.doc_id, sp.start, sp.end, sp.quote, sp.relation)
        if skey in seen_span_keys:
            raise Invalid("iqes_mq08_duplicate_span")
        seen_span_keys.add(skey)
        pos_key = (sp.doc_id, sp.start, sp.end)
        if sp.relation == "CLAIM":
            claim_positions.add(pos_key)
        elif sp.relation == "SUPPORT":
            support_positions.add(pos_key)
        elif sp.relation == "CONTRADICTION":
            contra_positions.add(pos_key)
        validated_spans.append(sp)

    # P1-13 & R3-P1-04: Identical (doc_id, start, end) can NEVER be both CLAIM and SUPPORT/CONTRADICTION, OR both SUPPORT and CONTRADICTION!
    if claim_positions & (support_positions | contra_positions):
        raise Invalid("iqes_mq08_self_referential_identical_claim_and_evidence_span")
    if support_positions & contra_positions:
        raise Invalid("iqes_mq08_conflicting_support_and_contradiction_same_span")

    # Business grounding rules (IQES §6.5 + P1-13 + R3-P1-04 + R3-P1-05)
    if not is_special:
        candidate_doc_ids = {"TARGET"} if mode == "absolute" else {"LEFT", "RIGHT"}
        evidence_doc_ids = {
            str(e["evidence_id"]) for e in (sealed_packet.get("evidence") or []) if isinstance(e, Mapping)
        }
        cited_docs = {sp.doc_id for sp in validated_spans}
        claim_spans = [sp for sp in validated_spans if sp.relation == "CLAIM"]
        support_spans = [sp for sp in validated_spans if sp.relation == "SUPPORT"]
        contra_spans = [sp for sp in validated_spans if sp.relation == "CONTRADICTION"]

        if dim == "factual_support":
            has_candidate_claim = any(sp.doc_id in candidate_doc_ids for sp in claim_spans)
            has_independent_support = any(sp.doc_id in evidence_doc_ids for sp in support_spans)
            has_independent_contra = any(sp.doc_id in evidence_doc_ids for sp in contra_spans)
            is_high_support = mode == "absolute" and type(decision) is int and decision >= 3
            is_zero_contra = mode == "absolute" and decision == 0
            # P1-13 & R3-P1-04: High factual_support score (>=3) or SUPPORTED CANNOT coexist with CONTRADICTED reason OR CONTRADICTION spans!
            if (is_high_support or "SUPPORTED" in reason_codes) and ("CONTRADICTED" in reason_codes or contra_spans):
                raise Invalid("iqes_mq08_high_score_conflicts_with_contradicted_reason_or_span")
            if is_zero_contra and "SUPPORTED" in reason_codes:
                raise Invalid("iqes_mq08_zero_score_conflicts_with_supported_reason")
            if "CONTRADICTED" in reason_codes or is_zero_contra:
                if not has_candidate_claim or not has_independent_contra:
                    raise Invalid("iqes_mq08_contradiction_requires_candidate_claim_and_independent_ev_contradiction")
            elif "SUPPORTED" in reason_codes or is_high_support:
                if not has_candidate_claim or not has_independent_support:
                    raise Invalid("iqes_mq08_factual_support_requires_candidate_claim_and_independent_ev_support")
        if mode == "pairwise":
            # P1-13 & R3-P1-05: Validate genuine missing sides, forbid both-sides-missing substantive votes & forbid missing side winning!
            valid_missing_sides: set[str] = set()
            for mside in missing_side_doc_ids:
                if mside not in ("LEFT", "RIGHT"):
                    raise Invalid(f"iqes_mq08_invalid_missing_side_doc_id:{mside}")
                side_text = docs.get(mside, "").strip()
                if side_text and side_text != _MISSING_SUBMISSION_PLACEHOLDER:
                    raise Invalid(f"iqes_mq08_false_missing_side_override:{mside}")
                valid_missing_sides.add(mside)
            # Also auto-detect empty/placeholder sides so caller cannot omit missing_side_doc_ids to vote for a blank side
            for side_id in ("LEFT", "RIGHT"):
                stxt = docs.get(side_id, "").strip()
                if not stxt or stxt == _MISSING_SUBMISSION_PLACEHOLDER:
                    valid_missing_sides.add(side_id)
            if valid_missing_sides == {"LEFT", "RIGHT"}:
                raise Invalid("iqes_mq08_pairwise_both_sides_missing_must_abstain_or_na")
            if decision in valid_missing_sides:
                raise Invalid(f"iqes_mq08_pairwise_missing_side_cannot_win:{decision}")
            needed_sides = {"LEFT", "RIGHT"} - valid_missing_sides
            if not needed_sides.issubset(cited_docs):
                raise Invalid(
                    f"iqes_mq08_pairwise_must_cite_both_sides:cited={sorted(cited_docs)}:required={sorted(needed_sides)}"
                )

    return {
        "valid": True,
        "task_id": tid,
        "dimension": dim,
        "mode": mode,
        "decision": decision,
        "reason_codes": list(reason_codes),
        "validated_spans": validated_spans,
        "receipt_sha256": sha256_canonical_json(dict(receipt)),
    }


def record_judge_task_and_vote_with_audit(
    *,
    store: V4IQESStore,
    eval_run_id: str,
    sealed_packet: Mapping[str, Any],
    packet_order: str,
    identity_map: Mapping[str, Any],
    judge_id: str,
    judge_role: str,
    model_family: str,
    raw_receipt: Mapping[str, Any],
    created_at_utc: str,
    missing_side_doc_ids: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Persist sealed task + judge vote (ALWAYS persisting rejected receipts with rejection_reason per MQ08!)."""
    store._require_writable()
    validate_judge_packet(sealed_packet)
    # Enforce anti-self-judging red line: DeepSeek production family CANNOT serve as independent J1/J2 judge!
    if judge_role in ("J1_INDEPENDENT_RESEARCH", "J2_INDEPENDENT_PROSE") and "deepseek" in model_family.lower():
        raise Invalid("iqes_mq08_deepseek_self_judging_forbidden")

    task_id = str(sealed_packet["task_id"])
    packet_sha = sha256_canonical_json(dict(sealed_packet))
    try:
        raw_sha = sha256_canonical_json(dict(raw_receipt)) if isinstance(raw_receipt, Mapping) else sha256_canonical_json({"raw": repr(raw_receipt)})
    except (Invalid, TypeError, ValueError, UnicodeEncodeError):
        raw_sha = sha256_canonical_json({"unserializable_raw": ascii(raw_receipt)})
    ts = normalize_utc_key(created_at_utc)
    rubric_ver = str(sealed_packet.get("rubric_version") or "R1")
    id_map_json = canonical_json_str(dict(identity_map))
    dim = str(sealed_packet["dimension"])
    mode = str(sealed_packet["mode"])

    receipt_valid = False
    rejection_reason: str | None = None
    decision_str: str | None = None
    reason_codes: list[str] = []
    spans_out: list[dict[str, Any]] = []
    try:
        checked = validate_judge_verdict_receipt(
            raw_receipt,
            sealed_packet=sealed_packet,
            missing_side_doc_ids=missing_side_doc_ids,
        )
        receipt_valid = True
        decision_str = str(checked["decision"])
        reason_codes = list(checked["reason_codes"])
        spans_out = [
            {
                "span_id": sp.span_id,
                "doc_id": sp.doc_id,
                "start": sp.start,
                "end": sp.end,
                "quote": sp.quote,
                "relation": sp.relation,
            }
            for sp in checked["validated_spans"]
        ]
    except (Invalid, TypeError, ValueError, KeyError, UnicodeEncodeError) as exc:
        # P1-15: Malformed JSON / lone-surrogate receipts MUST always persist cleanly as auditable rejected votes!
        receipt_valid = False
        rejection_reason = _sanitize_utf8_text(str(exc))

    vote_id = f"vote_{sha256_canonical_json({'task_id': task_id, 'judge_id': judge_id, 'raw_sha': raw_sha})[:24]}"
    task_row_obj = {
        "task_id": task_id,
        "eval_run_id": eval_run_id,
        "dimension": dim,
        "mode": mode,
        "rubric_version": rubric_ver,
        "packet_order": packet_order,
        "packet_sha256": packet_sha,
        "identity_map_encrypted_or_local_json": id_map_json,
        "created_at_utc": ts,
    }
    vote_row_obj = {
        "vote_id": vote_id,
        "task_id": task_id,
        "judge_id": judge_id,
        "judge_role": judge_role,
        "model_family": model_family,
        "receipt_valid": int(receipt_valid),
        "rejection_reason": rejection_reason,
        "decision_raw": decision_str,
        "reason_codes_json": canonical_json_str(reason_codes),
        "spans_json": canonical_json_str(spans_out),
        "raw_receipt_sha256": raw_sha,
        "created_at_utc": ts,
    }

    est_bytes = (
        len(canonical_json_str(task_row_obj).encode("utf-8"))
        + len(canonical_json_str(vote_row_obj).encode("utf-8"))
        + len(judge_id.encode("utf-8"))
        + len(judge_role.encode("utf-8"))
        + 1024
    ) * 2
    with store._atomic_write(additional_estimate_bytes=est_bytes) as conn:
        try:
            run_exists = conn.execute(
                "SELECT eval_run_id FROM iq_runs WHERE eval_run_id = ?",
                (eval_run_id,),
            ).fetchone()
            if run_exists is None:
                raise Invalid(f"iqes_mq08_unknown_eval_run:{eval_run_id}")

            existing_task = conn.execute(
                """
                SELECT eval_run_id, dimension, mode, rubric_version,
                       packet_order, packet_sha256, identity_map_encrypted_or_local_json
                FROM iq_judge_tasks WHERE task_id = ?
                """,
                (task_id,),
            ).fetchone()
            if existing_task is None:
                conn.execute(
                    """
                    INSERT INTO iq_judge_tasks (
                        task_id, eval_run_id, dimension, mode, rubric_version,
                        packet_order, packet_sha256, identity_map_encrypted_or_local_json, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    tuple(task_row_obj.values()),
                )
                store._append_seal_locked(
                    conn,
                    input_digest=packet_sha,
                    output_digest=sha256_canonical_json(task_row_obj),
                    actor=f"judge_task:{judge_role}",
                    created_at_utc=ts,
                    target_table="iq_judge_tasks",
                    target_pk=task_id,
                )
            else:
                # P1-14: Enforce ALL immutable bindings on existing tasks (run, order, identity_map, dimension, mode, rubric, packet)!
                for col_k, exp_val in (
                    ("eval_run_id", eval_run_id),
                    ("dimension", dim),
                    ("mode", mode),
                    ("rubric_version", rubric_ver),
                    ("packet_order", packet_order),
                    ("packet_sha256", packet_sha),
                    ("identity_map_encrypted_or_local_json", id_map_json),
                ):
                    if str(existing_task[col_k]) != str(exp_val):
                        raise Invalid(f"iqes_mq08_sealed_task_binding_conflict:{task_id}:{col_k}")

            # Duplicate vote by same judge_id on same task_id is strictly rejected (UNIQUE constraint + explicit check)
            dup = conn.execute(
                "SELECT vote_id FROM iq_judge_votes WHERE task_id = ? AND judge_id = ?",
                (task_id, judge_id),
            ).fetchone()
            if dup is not None:
                raise Invalid(f"iqes_mq08_duplicate_judge_vote:{task_id}:{judge_id}")

            conn.execute(
                """
                INSERT INTO iq_judge_votes (
                    vote_id, task_id, judge_id, judge_role, model_family,
                    receipt_valid, rejection_reason, decision_raw,
                    reason_codes_json, spans_json, raw_receipt_sha256, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tuple(vote_row_obj.values()),
            )
            seal = store._append_seal_locked(
                conn,
                input_digest=packet_sha,
                output_digest=sha256_canonical_json(vote_row_obj),
                actor=f"judge_audit:{judge_id}",
                created_at_utc=ts,
                target_table="iq_judge_votes",
                target_pk=vote_id,
            )
        except sqlite3.IntegrityError as exc:
            raise Invalid(f"iqes_mq08_vote_integrity_error:{exc}") from None

    return {
        "vote_id": vote_id,
        "task_id": task_id,
        "receipt_valid": receipt_valid,
        "rejection_reason": rejection_reason,
        "decision": decision_str,
        "seal": seal,
    }
