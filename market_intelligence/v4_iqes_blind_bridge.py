"""IQES V1.0 pure read-only blind benchmark adapter & anti-early-unblinding bridge (zero WAL/SHM sidecar writes)."""

from __future__ import annotations

import hashlib
from pathlib import Path
import shutil
import sqlite3
from typing import Any, Mapping

from .models import Invalid, digest, instant
from .v3_transport import normalize_utc_key
from .v4_blind import (
    SHANGHAI_TZ,
    _mask_submission_text,
    _parse_cutoff_hhmm,
    compute_blind_pair_utility,
)
from .v4_iqes_contracts import EXPECTED_PUBLISHED_ARTIFACTS
from .v4_iqes_integrity import open_sqlite_zero_sidecar_readonly
from .v4_iqes_store import V4IQESStore, _estimate_write_bytes, normalize_iso_trade_date
from .v4_iqes_types import canonical_json_str, loads_strict_json, sha256_canonical_json
from .v4_snapshot import v4_paths


class V4BlindReadOnlyAdapter:
    """Dedicated pure read-only reader for `v4/benchmark/blind_benchmark.sqlite3`.

    NEVER instantiates writable V4BlindBenchmarkStore, NEVER creates directories, and uses
    `open_sqlite_zero_sidecar_readonly` (direct `mode=ro&immutable=1` when clean, or isolated temp
    WAL copy when `-wal`/`-shm` exist) so `v4/benchmark/` has strictly ZERO bytes modified and ZERO
    `-shm` files created while preserving all uncheckpointed WAL rows!
    """

    def __init__(
        self,
        v4_data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
    ) -> None:
        vp = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
        self.benchmark_dir = vp.benchmark_dir
        self.db_path = vp.benchmark_dir / "blind_benchmark.sqlite3"
        self.db: sqlite3.Connection | None = None
        self._ro_temp_dir: Path | None = None
        if self.db_path.exists() or self.db_path.is_symlink():
            self.db, self._ro_temp_dir = open_sqlite_zero_sidecar_readonly(
                self.db_path,
                allowed_root=vp.benchmark_dir,
            )

    def close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None
        if self._ro_temp_dir is not None:
            shutil.rmtree(self._ro_temp_dir, ignore_errors=True)
            self._ro_temp_dir = None

    def __enter__(self) -> "V4BlindReadOnlyAdapter":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _require_db(self) -> sqlite3.Connection:
        if self.db is None:
            raise Invalid(f"iqes_blind_db_not_found:{self.db_path}")
        return self.db

    def load_window(self, window_id: str) -> dict[str, Any]:
        conn = self._require_db()
        row = conn.execute(
            "SELECT * FROM v4_benchmark_windows WHERE window_id = ?",
            (window_id,),
        ).fetchone()
        if row is None:
            raise Invalid(f"iqes_blind_window_not_found:{window_id}")
        sched_raw = loads_strict_json(str(row["scheduled_dates_json"]))
        if not isinstance(sched_raw, list) or len(sched_raw) != 20:
            raise Invalid(f"iqes_blind_window_invalid_scheduled_dates:{window_id}")
        sched_norm = [normalize_iso_trade_date(d) for d in sched_raw]
        if sched_norm != sorted(set(sched_norm)):
            raise Invalid(f"iqes_blind_window_non_monotonic_scheduled_dates:{window_id}")
        body = {
            "window_id": str(row["window_id"]),
            "competitor_name": str(row["competitor_name"]),
            "competitor_config": loads_strict_json(str(row["competitor_config_json"])),
            "formal_v4_version": str(row["formal_v4_version"]),
            "scheduled_trade_dates": sched_norm,
            "weights": loads_strict_json(str(row["weights_json"])),
            "initial_themes": loads_strict_json(str(row["initial_themes_json"])),
            "created_at_utc": str(row["created_at_utc"]),
        }
        if digest(body) != str(row["window_digest"]):
            raise Invalid(f"iqes_blind_window_digest_tampered:{window_id}")
        return {**body, "window_digest": str(row["window_digest"])}

    def load_prereq(self, window_id: str, trade_date: str) -> dict[str, Any]:
        conn = self._require_db()
        pr = conn.execute(
            "SELECT * FROM v4_benchmark_prereqs WHERE window_id = ? AND trade_date = ?",
            (window_id, trade_date),
        ).fetchone()
        if pr is None:
            raise Invalid(f"iqes_blind_prereq_not_found:{window_id}:{trade_date}")
        body = {
            "window_id": str(pr["window_id"]),
            "trade_date": str(pr["trade_date"]),
            "user_known_items": loads_strict_json(str(pr["user_known_items_json"])),
            "reference_events": loads_strict_json(str(pr["reference_events_json"])),
            "locked_at_utc": str(pr["locked_at_utc"]),
        }
        if digest(body) != str(pr["prereq_digest"]):
            raise Invalid(f"iqes_blind_prereq_digest_tampered:{window_id}:{trade_date}")
        return {**body, "prereq_digest": str(pr["prereq_digest"])}

    def _verify_pair_row(self, win: Mapping[str, Any], pair: sqlite3.Row) -> dict[str, Any]:
        """P1-12: Recompute raw hashes, schedule membership, non-empty texts, masked A/B texts, qualification & pair_digest."""
        window_id = str(pair["window_id"])
        td = normalize_iso_trade_date(pair["trade_date"])
        scheduled_dates = win.get("scheduled_trade_dates")
        if not isinstance(scheduled_dates, list) or td not in scheduled_dates:
            raise Invalid(f"iqes_blind_pair_trade_date_not_in_window:{window_id}:{td}")
        v4_slot = str(pair["v4_slot"])
        if v4_slot not in ("A", "B"):
            raise Invalid(f"iqes_blind_invalid_v4_slot:{window_id}:{td}:{v4_slot}")

        # R3-P1-03: Strict int check BEFORE any bool/int cast (rejects 0.5 / 1.5 floats & non-int types!)
        for flag_col in ("v4_missing", "comp_missing", "comp_config_valid", "cutoff_aligned", "is_qualified_pair"):
            raw_flag = pair[flag_col]
            if type(raw_flag) is not int or raw_flag not in (0, 1):
                raise Invalid(f"iqes_blind_invalid_flag_value:{window_id}:{td}:{flag_col}:{raw_flag!r}")

        v4_raw = str(pair["v4_raw_text"])
        comp_raw = str(pair["comp_raw_text"])
        v4_missing = bool(pair["v4_missing"])
        comp_missing = bool(pair["comp_missing"])
        comp_cfg_valid = bool(pair["comp_config_valid"])

        # P1-12: Non-missing submissions MUST contain non-whitespace text; missing submissions MUST have empty raw text!
        if not v4_missing and not v4_raw.strip():
            raise Invalid(f"iqes_blind_non_missing_v4_text_empty:{window_id}:{td}")
        if not comp_missing and not comp_raw.strip():
            raise Invalid(f"iqes_blind_non_missing_comp_text_empty:{window_id}:{td}")
        if v4_missing and v4_raw != "":
            raise Invalid(f"iqes_blind_missing_v4_has_nonempty_text:{window_id}:{td}")
        if comp_missing and comp_raw != "":
            raise Invalid(f"iqes_blind_missing_comp_has_nonempty_text:{window_id}:{td}")

        v4_sha_actual = hashlib.sha256(v4_raw.encode("utf-8")).hexdigest()
        comp_sha_actual = hashlib.sha256(comp_raw.encode("utf-8")).hexdigest()
        if v4_sha_actual != str(pair["v4_text_sha256"]) or comp_sha_actual != str(pair["comp_text_sha256"]):
            raise Invalid(f"iqes_blind_pair_text_hash_tampered:{window_id}:{td}")

        # Recompute frozen HH:MM cutoff alignment & invalid_reasons identically to v4_blind.py
        p_cutoff_sh = instant(str(pair["cutoff_utc"])).astimezone(SHANGHAI_TZ)
        exp_h_w, exp_m_w = _parse_cutoff_hhmm(str(win["competitor_config"]["cutoff_rule"]))
        rule_time_ok = (
            p_cutoff_sh.date().isoformat() == td
            and p_cutoff_sh.hour == exp_h_w
            and p_cutoff_sh.minute == exp_m_w
        )
        cutoff_aligned = bool(int(pair["cutoff_aligned"])) and rule_time_ok

        recomputed_reasons: list[str] = []
        if v4_missing:
            recomputed_reasons.append("v4_missing_submission")
        if comp_missing:
            recomputed_reasons.append("competitor_missing_submission")
        if str(pair["v4_version"]).strip() != str(win["formal_v4_version"]):
            recomputed_reasons.append(f"v4_version_mismatch:{pair['v4_version']}!={win['formal_v4_version']}")
        if not comp_cfg_valid:
            recomputed_reasons.append("competitor_config_invalid_or_degraded")
        if not cutoff_aligned:
            recomputed_reasons.append("cutoff_time_mismatch")
        recomputed_qualified = len(recomputed_reasons) == 0

        stored_reasons = loads_strict_json(str(pair["invalid_reasons_json"]))
        if stored_reasons != recomputed_reasons or bool(int(pair["is_qualified_pair"])) != recomputed_qualified:
            raise Invalid(f"iqes_blind_pair_qualification_tampered:{window_id}:{td}")

        # P1-12: Recompute option_a_masked & option_b_masked from raw text + v4_slot to detect identity leakage tampering!
        masked_v4 = _mask_submission_text(v4_raw, missing=v4_missing)
        masked_comp = _mask_submission_text(comp_raw, missing=comp_missing)
        exp_opt_a = masked_v4 if v4_slot == "A" else masked_comp
        exp_opt_b = masked_comp if v4_slot == "A" else masked_v4
        if str(pair["option_a_masked"]) != exp_opt_a or str(pair["option_b_masked"]) != exp_opt_b:
            raise Invalid(f"iqes_blind_masked_text_tampered:{window_id}:{td}")

        exp_pair_dig = digest(
            {
                "window_id": window_id,
                "trade_date": td,
                "cutoff_utc": str(pair["cutoff_utc"]),
                "v4_version": str(pair["v4_version"]),
                "v4_text_sha256": v4_sha_actual,
                "comp_text_sha256": comp_sha_actual,
                "v4_slot": v4_slot,
                "invalid_reasons": recomputed_reasons,
            }
        )
        if exp_pair_dig != str(pair["pair_digest"]):
            raise Invalid(f"iqes_blind_pair_digest_tampered:{window_id}:{td}")

        return {
            "window_id": window_id,
            "trade_date": td,
            "cutoff_utc": str(pair["cutoff_utc"]),
            "v4_version": str(pair["v4_version"]),
            "v4_slot": v4_slot,
            "v4_missing": v4_missing,
            "comp_missing": comp_missing,
            "v4_text_sha256": v4_sha_actual,
            "comp_text_sha256": comp_sha_actual,
            "option_a_masked": exp_opt_a,
            "option_b_masked": exp_opt_b,
            "is_qualified_pair": recomputed_qualified,
            "invalid_reasons": recomputed_reasons,
            "pair_digest": exp_pair_dig,
        }

    def load_pair_with_anti_unblinding(
        self,
        window_id: str,
        trade_date: str,
        *,
        require_score_locked_for_identity: bool = True,
    ) -> dict[str, Any]:
        """Read blind pair strictly honoring anti-early-unblinding: NEVER reveal v4_slot before score lock!"""
        win = self.load_window(window_id)
        conn = self._require_db()
        pair = conn.execute(
            "SELECT * FROM v4_benchmark_pairs WHERE window_id = ? AND trade_date = ?",
            (window_id, trade_date),
        ).fetchone()
        if pair is None:
            raise Invalid(f"iqes_blind_pair_not_found:{window_id}:{trade_date}")

        verified = self._verify_pair_row(win, pair)

        score = conn.execute(
            "SELECT * FROM v4_benchmark_subjective_scores WHERE window_id = ? AND trade_date = ?",
            (window_id, trade_date),
        ).fetchone()
        is_unblinded = False
        score_digest: str | None = None
        score_summary: dict[str, Any] | None = None
        if score is not None:
            raw_sa = loads_strict_json(str(score["option_a_scores_json"]))
            raw_sb = loads_strict_json(str(score["option_b_scores_json"]))
            recalc = compute_blind_pair_utility(
                scores_a=raw_sa,
                scores_b=raw_sb,
                v4_slot=verified["v4_slot"],
                v4_missing=verified["v4_missing"],
                comp_missing=verified["comp_missing"],
                weights=win["weights"],
            )
            if (
                recalc["v4_utility_exact"] != str(score["v4_utility_exact"])
                or recalc["comp_utility_exact"] != str(score["comp_utility_exact"])
                or recalc["v4_won"] != bool(int(score["v4_won"]))
            ):
                raise Invalid(f"iqes_blind_score_values_tampered:{window_id}:{trade_date}")
            exp_score_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": trade_date,
                    "scores_a": raw_sa,
                    "scores_b": raw_sb,
                    "option_a_summary_seconds": float(score["option_a_summary_seconds"]),
                    "option_a_brief_minutes": float(score["option_a_brief_minutes"]),
                    "option_b_summary_seconds": float(score["option_b_summary_seconds"]),
                    "option_b_brief_minutes": float(score["option_b_brief_minutes"]),
                    "v4_utility_exact": recalc["v4_utility_exact"],
                    "comp_utility_exact": recalc["comp_utility_exact"],
                    "scored_at_utc": str(score["scored_at_utc"]),
                }
            )
            if exp_score_dig != str(score["score_digest"]):
                raise Invalid(f"iqes_blind_score_digest_tampered:{window_id}:{trade_date}")
            is_unblinded = True
            score_digest = str(score["score_digest"])
            score_summary = {
                "v4_utility_exact": recalc["v4_utility_exact"],
                "comp_utility_exact": recalc["comp_utility_exact"],
                "v4_won": recalc["v4_won"],
                "scored_at_utc": str(score["scored_at_utc"]),
            }

        audit = conn.execute(
            "SELECT * FROM v4_benchmark_objective_audits WHERE window_id = ? AND trade_date = ?",
            (window_id, trade_date),
        ).fetchone()
        audit_digest: str | None = None
        if audit is not None:
            day_keys = loads_strict_json(str(audit["v4_unique_delta_keys_json"]))
            au_counts = [
                int(audit["v4_major_fact_errors"]),
                int(audit["v4_duplicate_items"]),
                int(audit["v4_total_delivered_items"]),
                int(audit["v4_covered_ref_events"]),
                int(audit["ref_events_total"]),
                int(audit["v4_traceable_facts"]),
                int(audit["v4_total_important_facts"]),
                int(audit["v4_invalidation_covered_judgments"]),
                int(audit["v4_total_verifiable_judgments"]),
            ]
            exp_au_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": trade_date,
                    "unique_keys": day_keys,
                    "v4_major_fact_errors": int(audit["v4_major_fact_errors"]),
                    "counts": au_counts,
                    "audited_at_utc": str(audit["audited_at_utc"]),
                }
            )
            if exp_au_dig != str(audit["audit_digest"]):
                raise Invalid(f"iqes_blind_audit_digest_tampered:{window_id}:{trade_date}")
            audit_digest = str(audit["audit_digest"])

        if require_score_locked_for_identity and not is_unblinded:
            raise Invalid(f"iqes_early_unblinding_forbidden:{window_id}:{trade_date}")

        out: dict[str, Any] = {
            "window_id": window_id,
            "trade_date": trade_date,
            "cutoff_utc": verified["cutoff_utc"],
            "is_qualified_pair": verified["is_qualified_pair"],
            "is_unblinded": is_unblinded,
            "pair_digest": verified["pair_digest"],
            "score_digest": score_digest,
            "audit_digest": audit_digest,
            "option_a_masked": verified["option_a_masked"],
            "option_b_masked": verified["option_b_masked"],
        }
        if is_unblinded:
            out["v4_slot"] = verified["v4_slot"]
            out["v4_version"] = verified["v4_version"]
            out["v4_text_sha256"] = verified["v4_text_sha256"]
            out["comp_text_sha256"] = verified["comp_text_sha256"]
            out["score_summary"] = score_summary
        return out

    def count_all_and_qualified_pairs(self, window_id: str) -> dict[str, int]:
        """MQ02 & P1-12: Re-verify EVERY sealed pair row via `_verify_pair_row` before counting qualified/invalid pairs."""
        win = self.load_window(window_id)
        conn = self._require_db()
        rows = conn.execute(
            "SELECT * FROM v4_benchmark_pairs WHERE window_id = ? ORDER BY trade_date ASC",
            (window_id,),
        ).fetchall()
        total = len(rows)
        qualified = 0
        for r in rows:
            verified = self._verify_pair_row(win, r)
            if verified["is_qualified_pair"]:
                qualified += 1
        invalid_cnt = total - qualified
        return {"total_pairs": total, "qualified_pairs": qualified, "invalid_pairs": invalid_cnt}


def link_blind_pair_to_iqes(
    *,
    store: V4IQESStore,
    blind_adapter: V4BlindReadOnlyAdapter,
    window_id: str,
    trade_date: str,
    eval_run_id: str,
    itemized_evidence: Mapping[str, Any],
    linked_at_utc: str,
    allow_pre_unblind_metadata_only: bool = False,
) -> dict[str, Any]:
    """Create cryptographically bound, append-only versioned link between `v4_blind.py` & `iq_blind_links` (P1-11, P2-2)."""
    store._require_writable()
    td_norm = normalize_iso_trade_date(trade_date)
    pair_info = blind_adapter.load_pair_with_anti_unblinding(
        window_id,
        td_norm,
        require_score_locked_for_identity=(not allow_pre_unblind_metadata_only),
    )
    ev_digest = sha256_canonical_json(dict(itemized_evidence))
    ts = normalize_utc_key(linked_at_utc)
    pair_cutoff_norm = normalize_utc_key(str(pair_info["cutoff_utc"]))
    est_bytes = _estimate_write_bytes(window_id, td_norm, eval_run_id, pair_info, dict(itemized_evidence), ts)

    with store._atomic_write(additional_estimate_bytes=est_bytes) as conn:
        try:
            # P1-11, R3-P1-02 & R3-P1-07: Verify eval_run_id exists, matches trade_date, is formal/prospective/PIT,
            # has complete 6 published artifacts, AND has as_of_utc <= pair.cutoff_utc!
            run_row = conn.execute(
                """
                SELECT eval_run_id, trade_date, as_of_utc, source_record_kind, corpus_split,
                       source_replay_tag, eligible_for_forward_stats
                FROM iq_runs WHERE eval_run_id = ?
                """,
                (eval_run_id,),
            ).fetchone()
            if run_row is None:
                raise Invalid(f"iqes_blind_link_unknown_eval_run:{eval_run_id}")
            if str(run_row["trade_date"]) != td_norm:
                raise Invalid(
                    f"iqes_blind_link_trade_date_mismatch:run={run_row['trade_date']}:pair={td_norm}"
                )
            if str(run_row["source_record_kind"]) != "formal" or str(run_row["corpus_split"]) != "prospective":
                raise Invalid(
                    f"iqes_blind_link_requires_formal_prospective_run:kind={run_row['source_record_kind']}:split={run_row['corpus_split']}"
                )
            if str(run_row["source_replay_tag"]) != "point_in_time" or int(run_row["eligible_for_forward_stats"]) != 1:
                raise Invalid("iqes_blind_link_requires_point_in_time_forward_eligible_run")

            # R3-P1-02: Enforce formal prospective run linked to blind test has ALL 6 published artifacts!
            art_rows = conn.execute(
                "SELECT relative_name FROM iq_artifacts WHERE eval_run_id = ?",
                (eval_run_id,),
            ).fetchall()
            art_names = [str(a["relative_name"]) for a in art_rows]
            if len(art_names) != len(EXPECTED_PUBLISHED_ARTIFACTS) or set(art_names) != set(EXPECTED_PUBLISHED_ARTIFACTS):
                raise Invalid(f"iqes_blind_link_run_missing_published_artifacts:{eval_run_id}:{sorted(art_names)}")

            # R3-P1-07: Run cutoff `as_of_utc` MUST NOT exceed blind pair's frozen `cutoff_utc` (prevents post-cutoff/post-score leakage)!
            run_as_of_dt = instant(normalize_utc_key(str(run_row["as_of_utc"])))
            if run_as_of_dt > instant(pair_cutoff_norm):
                raise Invalid(
                    f"iqes_blind_link_run_as_of_after_pair_cutoff:run={run_row['as_of_utc']}:pair_cutoff={pair_cutoff_norm}"
                )
            if pair_info.get("score_summary") is not None:
                scored_at = normalize_utc_key(str(pair_info["score_summary"]["scored_at_utc"]))
                if run_as_of_dt > instant(scored_at):
                    raise Invalid(
                        f"iqes_blind_link_run_as_of_after_scored_at:run={run_row['as_of_utc']}:scored_at={scored_at}"
                    )

            # R3-P1-06: Enforce GLOBAL window+trade_date uniqueness across eval_run_id AND pair_digest!
            wd_existing = conn.execute(
                """
                SELECT link_id, eval_run_id, link_version, pair_cutoff_utc, pair_digest,
                       score_digest, audit_digest, is_unblinded, itemized_evidence_digest
                FROM iq_blind_links
                WHERE window_id = ? AND trade_date = ?
                ORDER BY link_version DESC LIMIT 1
                """,
                (window_id, td_norm),
            ).fetchone()
            next_version = 1
            supersedes_link_id: str | None = None
            if wd_existing is not None:
                if str(wd_existing["eval_run_id"]) != eval_run_id:
                    raise Invalid(
                        f"iqes_blind_link_window_date_eval_run_conflict:{window_id}:{td_norm}:existing={wd_existing['eval_run_id']}:new={eval_run_id}"
                    )
                if str(wd_existing["pair_digest"]) != str(pair_info["pair_digest"]):
                    raise Invalid("iqes_blind_link_pair_digest_immutable_conflict")
                if str(wd_existing["pair_cutoff_utc"]) != pair_cutoff_norm:
                    raise Invalid("iqes_blind_link_pair_cutoff_immutable_conflict")
                if int(wd_existing["is_unblinded"]) == 1 and not pair_info["is_unblinded"]:
                    raise Invalid("iqes_blind_link_cannot_revert_unblinded_state")
                if wd_existing["score_digest"] is not None and pair_info["score_digest"] != str(wd_existing["score_digest"]):
                    raise Invalid("iqes_blind_link_score_digest_immutable_conflict")
                if wd_existing["audit_digest"] is not None and pair_info["audit_digest"] != str(wd_existing["audit_digest"]):
                    raise Invalid("iqes_blind_link_audit_digest_immutable_conflict")
                same_state = (
                    str(wd_existing["pair_digest"]) == str(pair_info["pair_digest"])
                    and (wd_existing["score_digest"] == pair_info["score_digest"])
                    and (wd_existing["audit_digest"] == pair_info["audit_digest"])
                    and int(wd_existing["is_unblinded"]) == int(bool(pair_info["is_unblinded"]))
                    and str(wd_existing["itemized_evidence_digest"]) == ev_digest
                )
                if same_state:
                    raise Invalid("iqes_blind_link_duplicate_state_version")
                next_version = int(wd_existing["link_version"]) + 1
                supersedes_link_id = str(wd_existing["link_id"])

            link_id = f"blink_{sha256_canonical_json({'window_id': window_id, 'trade_date': td_norm, 'eval_run_id': eval_run_id, 'v': next_version})[:24]}"
            link_body = {
                "link_id": link_id,
                "window_id": window_id,
                "trade_date": td_norm,
                "eval_run_id": eval_run_id,
                "link_version": next_version,
                "supersedes_link_id": supersedes_link_id,
                "pair_cutoff_utc": pair_cutoff_norm,
                "pair_digest": pair_info["pair_digest"],
                "score_digest": pair_info["score_digest"],
                "audit_digest": pair_info["audit_digest"],
                "is_unblinded": int(bool(pair_info["is_unblinded"])),
                "itemized_evidence_digest": ev_digest,
                "linked_at_utc": ts,
            }
            conn.execute(
                """
                INSERT INTO iq_blind_links (
                    link_id, window_id, trade_date, eval_run_id, link_version, supersedes_link_id,
                    pair_cutoff_utc, pair_digest, score_digest, audit_digest, is_unblinded,
                    itemized_evidence_digest, linked_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tuple(link_body.values()),
            )
            seal = store._append_seal_locked(
                conn,
                input_digest=str(pair_info["pair_digest"]),
                output_digest=sha256_canonical_json(link_body),
                actor="iqes_blind_bridge",
                created_at_utc=ts,
                target_table="iq_blind_links",
                target_pk=link_id,
            )
        except sqlite3.IntegrityError as exc:
            raise Invalid(f"iqes_blind_link_integrity_error:{exc}") from None
    return {**link_body, "seal": seal}
