"""V4 W0-F paired blind benchmark kit vs ChatGPT Scheduled Tasks with anti-tamper & two-stage stop-loss."""

from __future__ import annotations

from datetime import date, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
import hashlib
import json
from pathlib import Path
import re
import secrets
import sqlite3
from typing import Any, Callable, Mapping, Sequence

from .models import Invalid, digest, instant
from .v3_calendar import build_builtin_v3_calendar, next_trading_day
from .v3_transport import advisory_file_lock, normalize_utc_key
from .v4_snapshot import v4_paths

SHANGHAI_TZ = timezone(timedelta(hours=8))

CANONICAL_COMPETITOR_NAME = "ChatGPT Scheduled Tasks"
CANONICAL_WEIGHTS: dict[str, int] = {
    "info_delta_unique": 25,
    "fact_accuracy_coverage": 20,
    "expectation_chain": 15,
    "falsification_continuity": 15,
    "verifiable_scenarios": 15,
    "efficiency_relevance": 10,
}
STAGE1_SCREENING_DAYS = 8
STAGE1_MIN_WIN_DAYS = 5
STAGE1_MIN_UNIQUE_DELTA_DAYS = 3
STAGE1_HARD_STOP_MAX_WIN_DAYS = 3
STAGE2_ACCEPTANCE_DAYS = 20
STAGE2_MIN_RELATIVE_LIFT = Fraction(15, 100)
STAGE2_MAX_SUMMARY_SECONDS = 60
STAGE2_MAX_BRIEF_MINUTES = 5
STAGE2_MAX_REPEAT_RATE = Fraction(10, 100)
STAGE2_MIN_EVENT_RECALL = Fraction(85, 100)
STAGE2_MIN_TRACEABILITY = Fraction(1, 1)
STAGE2_MIN_INVALIDATION_COV = Fraction(1, 1)

# P1-14: Comprehensive identity masking eliminating standalone V4 / GPT / ChatGPT / Wave 0 / product-specific titles!
_IDENTITY_MASK_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:V4(?:\.\d+)?|V3(?:\.\d+)?|Wave\s*0|ChatGPT(?:\s*Scheduled\s*Tasks)?|GPT-[A-Za-z0-9.\-]+|OpenAI|DeepSeek|Claude|Gemini|Antigravity|v4_daily|a-share-market-intelligence)(?![A-Za-z0-9])|盘后研究情报(?:日报)?|盘后极速摘要|研究情报内核)",
    re.IGNORECASE,
)

_CUTOFF_HHMM_RE = re.compile(r"\b([01]?\d|2[0-3]):([0-5]\d)\b")


def _parse_cutoff_hhmm(cutoff_rule: str) -> tuple[int, int]:
    m = _CUTOFF_HHMM_RE.search(str(cutoff_rule or ""))
    if not m:
        raise Invalid(f"v4_blind_cutoff_rule_missing_hhmm:{cutoff_rule}")
    return int(m.group(1)), int(m.group(2))


def _blind_anonymize_invalid_reasons(reasons: Sequence[str]) -> list[str]:
    """Hide system identity in pre-scoring blind packet invalid_reasons (P1-14)."""
    out: list[str] = []
    for r in reasons:
        if r in ("v4_missing_submission", "competitor_missing_submission"):
            if "single_side_missing_submission" not in out:
                out.append("single_side_missing_submission")
        elif r.startswith("v4_version_mismatch:"):
            out.append("version_mismatch")
        elif r == "competitor_config_invalid_or_degraded":
            out.append("system_config_invalid_or_degraded")
        else:
            out.append(str(r))
    return out

_BLIND_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS v4_benchmark_windows (
    window_id TEXT PRIMARY KEY,
    competitor_name TEXT NOT NULL,
    competitor_config_json TEXT NOT NULL,
    formal_v4_version TEXT NOT NULL,
    scheduled_dates_json TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    initial_themes_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    window_digest TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS v4_benchmark_prereqs (
    window_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    user_known_items_json TEXT NOT NULL,
    reference_events_json TEXT NOT NULL,
    locked_at_utc TEXT NOT NULL,
    prereq_digest TEXT NOT NULL,
    PRIMARY KEY (window_id, trade_date),
    FOREIGN KEY (window_id) REFERENCES v4_benchmark_windows(window_id)
);

CREATE TABLE IF NOT EXISTS v4_benchmark_pairs (
    window_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    cutoff_utc TEXT NOT NULL,
    v4_version TEXT NOT NULL,
    v4_missing INTEGER NOT NULL,
    v4_raw_text TEXT NOT NULL,
    v4_text_sha256 TEXT NOT NULL,
    comp_missing INTEGER NOT NULL,
    comp_raw_text TEXT NOT NULL,
    comp_text_sha256 TEXT NOT NULL,
    comp_config_valid INTEGER NOT NULL,
    cutoff_aligned INTEGER NOT NULL,
    v4_slot TEXT NOT NULL,
    option_a_masked TEXT NOT NULL,
    option_b_masked TEXT NOT NULL,
    is_qualified_pair INTEGER NOT NULL,
    invalid_reasons_json TEXT NOT NULL,
    sealed_at_utc TEXT NOT NULL,
    pair_digest TEXT NOT NULL,
    PRIMARY KEY (window_id, trade_date),
    FOREIGN KEY (window_id) REFERENCES v4_benchmark_windows(window_id)
);

CREATE TABLE IF NOT EXISTS v4_benchmark_subjective_scores (
    window_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    option_a_scores_json TEXT NOT NULL,
    option_b_scores_json TEXT NOT NULL,
    option_a_summary_seconds REAL NOT NULL,
    option_a_brief_minutes REAL NOT NULL,
    option_b_summary_seconds REAL NOT NULL,
    option_b_brief_minutes REAL NOT NULL,
    v4_utility_exact TEXT NOT NULL,
    comp_utility_exact TEXT NOT NULL,
    v4_won INTEGER NOT NULL,
    shared_na_dimensions_json TEXT NOT NULL,
    scored_at_utc TEXT NOT NULL,
    score_digest TEXT NOT NULL,
    PRIMARY KEY (window_id, trade_date),
    FOREIGN KEY (window_id, trade_date) REFERENCES v4_benchmark_pairs(window_id, trade_date)
);

CREATE TABLE IF NOT EXISTS v4_benchmark_objective_audits (
    window_id TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    v4_unique_delta_keys_json TEXT NOT NULL,
    v4_major_fact_errors INTEGER NOT NULL,
    v4_duplicate_items INTEGER NOT NULL,
    v4_total_delivered_items INTEGER NOT NULL,
    v4_covered_ref_events INTEGER NOT NULL,
    ref_events_total INTEGER NOT NULL,
    v4_traceable_facts INTEGER NOT NULL,
    v4_total_important_facts INTEGER NOT NULL,
    v4_invalidation_covered_judgments INTEGER NOT NULL,
    v4_total_verifiable_judgments INTEGER NOT NULL,
    safety_review_triggered INTEGER NOT NULL,
    notes TEXT NOT NULL,
    audited_at_utc TEXT NOT NULL,
    audit_digest TEXT NOT NULL,
    PRIMARY KEY (window_id, trade_date),
    FOREIGN KEY (window_id, trade_date) REFERENCES v4_benchmark_subjective_scores(window_id, trade_date)
);
"""


def _parse_iso_date(val: str, field_name: str) -> str:
    if type(val) is not str or len(val) != 10:
        raise Invalid(f"v4_blind_invalid_{field_name}:{val}")
    try:
        date.fromisoformat(val)
    except ValueError as exc:
        raise Invalid(f"v4_blind_invalid_{field_name}:{val}") from exc
    return val


def _frac_str(f: Fraction) -> str:
    return f"{f.numerator}/{f.denominator}" if f.denominator != 1 else str(f.numerator)


def _frac_q4(f: Fraction) -> str:
    d = Decimal(f.numerator) / Decimal(f.denominator)
    return str(d.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def _mask_submission_text(raw_text: str, *, missing: bool) -> str:
    if missing:
        return "【当日未按截止时间提交交付内容】"
    cleaned = _IDENTITY_MASK_RE.sub("[参测系统]", str(raw_text or "").strip())
    return cleaned


def compute_blind_pair_utility(
    *,
    scores_a: Mapping[str, Any],
    scores_b: Mapping[str, Any],
    v4_slot: str,
    v4_missing: bool,
    comp_missing: bool,
    weights: Mapping[str, int] = CANONICAL_WEIGHTS,
) -> dict[str, Any]:
    """Compute exact Fraction daily utility scores enforcing symmetric N/A renormalization & zero-for-missing."""
    if v4_slot not in ("A", "B"):
        raise Invalid(f"v4_blind_invalid_slot:{v4_slot}")
    expected_dims = set(weights.keys())
    if set(scores_a.keys()) != expected_dims or set(scores_b.keys()) != expected_dims:
        raise Invalid("v4_blind_score_dimensions_mismatch")

    shared_na: list[str] = []
    applicable_weight_sum = 0
    num_a = Fraction(0)
    num_b = Fraction(0)

    for dim in sorted(expected_dims):
        va = scores_a[dim]
        vb = scores_b[dim]
        is_na_a = va == "N/A"
        is_na_b = vb == "N/A"
        if is_na_a != is_na_b:
            # BLUEPRINT_V4 §9.3: Asymmetric N/A is strictly forbidden (missing side must receive 0!)
            raise Invalid(f"v4_asymmetric_na_forbidden:{dim}")
        if is_na_a and is_na_b:
            shared_na.append(dim)
            continue
        if type(va) is not int or va < 0 or va > 5:
            raise Invalid(f"v4_blind_invalid_score_a:{dim}:{va}")
        if type(vb) is not int or vb < 0 or vb > 5:
            raise Invalid(f"v4_blind_invalid_score_b:{dim}:{vb}")
        w = int(weights[dim])
        applicable_weight_sum += w
        num_a += Fraction(w * va, 5)
        num_b += Fraction(w * vb, 5)

    if applicable_weight_sum <= 0:
        raise Invalid("v4_blind_all_dimensions_na_empty_denominator")

    # Renormalize shared applicable weights to 100-point scale using exact Fraction
    scale = Fraction(100, applicable_weight_sum)
    util_a = num_a * scale
    util_b = num_b * scale

    v4_util = Fraction(0) if v4_missing else (util_a if v4_slot == "A" else util_b)
    comp_util = Fraction(0) if comp_missing else (util_b if v4_slot == "A" else util_a)
    # Tie NEVER counts as win!
    v4_won = bool(v4_util > comp_util)
    return {
        "v4_utility": v4_util,
        "comp_utility": comp_util,
        "v4_utility_exact": _frac_str(v4_util),
        "comp_utility_exact": _frac_str(comp_util),
        "v4_utility_display": _frac_q4(v4_util),
        "comp_utility_display": _frac_q4(comp_util),
        "v4_won": v4_won,
        "shared_na_dimensions": shared_na,
        "applicable_weight_sum": applicable_weight_sum,
    }


class V4BlindBenchmarkStore:
    """Anti-tamper paired blind benchmark store under isolated v4/benchmark/."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        *,
        v3_data_dir: str | Path | None = None,
    ) -> None:
        self.paths = v4_paths(data_dir, v3_data_dir=v3_data_dir)
        self.bench_dir = self.paths.benchmark_dir
        self.bench_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.bench_dir / "blind_benchmark.sqlite3"
        self.lock_path = self.bench_dir / ".v4_benchmark.lock"
        self.db = sqlite3.connect(str(self.db_path))
        self.db.row_factory = sqlite3.Row
        with advisory_file_lock(self.lock_path):
            self.db.execute("PRAGMA page_size = 4096;")
            self.db.execute("PRAGMA journal_mode = WAL;")
            self.db.execute("PRAGMA synchronous = NORMAL;")
            self.db.execute("PRAGMA foreign_keys = ON;")
            self.db.executescript(_BLIND_SCHEMA_SQL)
            self.db.commit()

    def close(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None

    def __enter__(self) -> "V4BlindBenchmarkStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def create_window(
        self,
        *,
        window_id: str,
        formal_v4_version: str,
        scheduled_trade_dates: Sequence[str],
        competitor_config: Mapping[str, Any],
        created_at_utc: str,
        competitor_name: str = CANONICAL_COMPETITOR_NAME,
        weights: Mapping[str, int] | None = None,
        initial_themes: Sequence[str] = ("semiconductor", "robotics", "power_energy"),
        calendar: Any | None = None,
    ) -> dict[str, Any]:
        """Freeze a 20-trading-day paired blind benchmark window (immutable once created; forbids weight/date edits)."""
        wid = str(window_id or "").strip()
        if not wid or len(wid) > 80:
            raise Invalid("v4_blind_invalid_window_id")
        if competitor_name != CANONICAL_COMPETITOR_NAME:
            raise Invalid(f"v4_blind_competitor_must_be_canonical:{competitor_name}")
        fver = str(formal_v4_version or "").strip()
        if not fver:
            raise Invalid("v4_blind_missing_formal_v4_version")

        # Require strongest competitor config metadata (forbids weakened/empty competitor setup!)
        if not isinstance(competitor_config, Mapping):
            raise Invalid("v4_blind_competitor_config_required")
        for req_k in ("model", "prompt_version", "cutoff_rule"):
            v = competitor_config.get(req_k)
            if type(v) is not str or not v.strip():
                raise Invalid(f"v4_blind_competitor_config_missing:{req_k}")
        # P1-11: Validate frozen HH:MM cutoff rule at window creation!
        _parse_cutoff_hhmm(str(competitor_config["cutoff_rule"]))
        if competitor_config.get("web_search_enabled") is not True:
            raise Invalid("v4_blind_competitor_must_enable_strongest_web_search")
        if competitor_config.get("memory_enabled") is not True:
            raise Invalid("v4_blind_competitor_must_enable_strongest_memory")

        # Weights MUST strictly equal canonical 25/20/15/15/15/10 = 100
        eff_weights = dict(CANONICAL_WEIGHTS) if weights is None else {str(k): int(v) for k, v in weights.items()}
        if eff_weights != CANONICAL_WEIGHTS:
            raise Invalid("v4_blind_weights_must_match_frozen_contract")

        # Validate 20 strictly CONTIGUOUS valid trading dates (P1-11: forbid skipping unfavorable sessions!)
        dates_list = [_parse_iso_date(str(d), "scheduled_trade_date") for d in scheduled_trade_dates]
        if len(dates_list) != STAGE2_ACCEPTANCE_DAYS:
            raise Invalid(f"v4_blind_window_must_have_20_dates:{len(dates_list)}")
        if dates_list != sorted(set(dates_list)):
            raise Invalid("v4_blind_scheduled_dates_must_be_strictly_ascending_unique")
        cal = calendar if calendar is not None else build_builtin_v3_calendar()
        for idx_d, d in enumerate(dates_list):
            if not cal.is_trading_day(d):
                raise Invalid(f"v4_blind_non_trading_date_in_window:{d}")
            if idx_d > 0:
                exp_next = next_trading_day(cal, dates_list[idx_d - 1])
                if exp_next is None or d != exp_next:
                    raise Invalid(f"v4_blind_scheduled_dates_not_contiguous:{dates_list[idx_d - 1]}->{d}")

        created_u = normalize_utc_key(created_at_utc)
        themes_list = [str(t) for t in initial_themes]
        body = {
            "window_id": wid,
            "competitor_name": competitor_name,
            "competitor_config": dict(competitor_config),
            "formal_v4_version": fver,
            "scheduled_trade_dates": dates_list,
            "weights": eff_weights,
            "initial_themes": themes_list,
            "created_at_utc": created_u,
        }
        w_digest = digest(body)

        with advisory_file_lock(self.lock_path):
            existing = self.db.execute(
                "SELECT window_digest FROM v4_benchmark_windows WHERE window_id = ?", (wid,)
            ).fetchone()
            if existing is not None:
                raise Invalid(f"v4_blind_window_already_frozen_immutable:{wid}")
            with self.db:
                self.db.execute(
                    """
                    INSERT INTO v4_benchmark_windows (
                        window_id, competitor_name, competitor_config_json, formal_v4_version,
                        scheduled_dates_json, weights_json, initial_themes_json, created_at_utc, window_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        wid,
                        competitor_name,
                        json.dumps(dict(competitor_config), ensure_ascii=False, sort_keys=True),
                        fver,
                        json.dumps(dates_list, ensure_ascii=False),
                        json.dumps(eff_weights, ensure_ascii=False, sort_keys=True),
                        json.dumps(themes_list, ensure_ascii=False),
                        created_u,
                        w_digest,
                    ),
                )
        return {**body, "window_digest": w_digest}

    def _get_window(self, window_id: str) -> dict[str, Any]:
        row = self.db.execute(
            "SELECT * FROM v4_benchmark_windows WHERE window_id = ?", (window_id,)
        ).fetchone()
        if row is None:
            raise Invalid(f"v4_blind_window_not_found:{window_id}")
        return {
            "window_id": str(row["window_id"]),
            "competitor_name": str(row["competitor_name"]),
            "competitor_config": json.loads(row["competitor_config_json"]),
            "formal_v4_version": str(row["formal_v4_version"]),
            "scheduled_trade_dates": json.loads(row["scheduled_dates_json"]),
            "weights": json.loads(row["weights_json"]),
            "initial_themes": json.loads(row["initial_themes_json"]),
            "created_at_utc": str(row["created_at_utc"]),
            "window_digest": str(row["window_digest"]),
        }

    def register_day_prerequisites(
        self,
        *,
        window_id: str,
        trade_date: str,
        user_known_items: Sequence[str],
        reference_events: Sequence[Mapping[str, Any]],
        locked_at_utc: str,
    ) -> dict[str, Any]:
        """Freeze user's pre-reading known items & independent daily reference event set BEFORE sealing/scoring."""
        win = self._get_window(window_id)
        td = _parse_iso_date(trade_date, "trade_date")
        if td not in win["scheduled_trade_dates"]:
            raise Invalid(f"v4_blind_trade_date_not_in_window:{td}")
        locked_u = normalize_utc_key(locked_at_utc)

        known_clean = [str(x).strip() for x in user_known_items if str(x).strip()]
        refs_clean: list[dict[str, Any]] = []
        seen_keys: set[str] = set()
        for re_item in reference_events:
            if not isinstance(re_item, Mapping):
                raise Invalid("v4_blind_reference_event_not_mapping")
            ek = str(re_item.get("event_key") or "").strip()
            tt = str(re_item.get("title") or "").strip()
            sb = str(re_item.get("source_basis") or "").strip()
            if not ek or not tt or not sb or ek in seen_keys:
                raise Invalid("v4_blind_invalid_or_duplicate_reference_event")
            seen_keys.add(ek)
            kbc_raw = re_item.get("known_before_cutoff", True)
            if type(kbc_raw) is not bool:
                raise Invalid("v4_blind_known_before_cutoff_must_be_bool")
            refs_clean.append(
                {
                    "event_key": ek,
                    "title": tt,
                    "source_basis": sb,
                    "known_before_cutoff": kbc_raw,
                }
            )

        body = {
            "window_id": window_id,
            "trade_date": td,
            "user_known_items": known_clean,
            "reference_events": refs_clean,
            "locked_at_utc": locked_u,
        }
        p_digest = digest(body)

        with advisory_file_lock(self.lock_path):
            # Refuse modifying prerequisites once locked or after pair sealing (anti-cheating!)
            if self.db.execute(
                "SELECT 1 FROM v4_benchmark_prereqs WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone():
                raise Invalid(f"v4_blind_prereqs_already_locked_immutable:{td}")
            if self.db.execute(
                "SELECT 1 FROM v4_benchmark_pairs WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone():
                raise Invalid(f"v4_blind_cannot_register_prereqs_after_sealing:{td}")
            with self.db:
                self.db.execute(
                    """
                    INSERT INTO v4_benchmark_prereqs (
                        window_id, trade_date, user_known_items_json, reference_events_json,
                        locked_at_utc, prereq_digest
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window_id,
                        td,
                        json.dumps(known_clean, ensure_ascii=False),
                        json.dumps(refs_clean, ensure_ascii=False, sort_keys=True),
                        locked_u,
                        p_digest,
                    ),
                )
        return {**body, "prereq_digest": p_digest}

    def seal_pair_and_blind(
        self,
        *,
        window_id: str,
        trade_date: str,
        cutoff_utc: str,
        v4_version: str,
        v4_raw_text: str | None,
        comp_raw_text: str | None,
        sealed_at_utc: str,
        v4_missing: bool = False,
        comp_missing: bool = False,
        comp_config_valid: bool = True,
        cutoff_aligned: bool = True,
        rng_bit: Callable[[], int] | None = None,
    ) -> dict[str, Any]:
        """Seal both systems' raw artifacts & produce an anonymized A/B blind evaluation packet (hides v4_slot!)."""
        win = self._get_window(window_id)
        td = _parse_iso_date(trade_date, "trade_date")
        if td not in win["scheduled_trade_dates"]:
            raise Invalid(f"v4_blind_trade_date_not_in_window:{td}")
        cutoff_u = normalize_utc_key(cutoff_utc)
        sealed_u = normalize_utc_key(sealed_at_utc)
        # P1-11: Enforce cutoff_utc falls on target trade_date & matches frozen HH:MM cutoff_rule in Asia/Shanghai!
        cutoff_sh_dt = instant(cutoff_u).astimezone(SHANGHAI_TZ)
        cutoff_sh_date = cutoff_sh_dt.date().isoformat()
        if cutoff_sh_date != td:
            raise Invalid(f"v4_blind_cutoff_date_mismatch:{cutoff_sh_date}!={td}")
        if sealed_u < cutoff_u:
            raise Invalid(f"v4_blind_sealed_before_cutoff:{sealed_u}<{cutoff_u}")

        exp_h, exp_m = _parse_cutoff_hhmm(str(win["competitor_config"]["cutoff_rule"]))
        rule_time_matches = (cutoff_sh_dt.hour == exp_h and cutoff_sh_dt.minute == exp_m)
        effective_cutoff_aligned = bool(cutoff_aligned) and rule_time_matches

        v4_raw = "" if v4_missing else str(v4_raw_text or "")
        comp_raw = "" if comp_missing else str(comp_raw_text or "")
        if not v4_missing and not v4_raw.strip():
            raise Invalid("v4_blind_non_missing_v4_text_empty")
        if not comp_missing and not comp_raw.strip():
            raise Invalid("v4_blind_non_missing_comp_text_empty")

        invalid_reasons: list[str] = []
        if v4_missing:
            invalid_reasons.append("v4_missing_submission")
        if comp_missing:
            invalid_reasons.append("competitor_missing_submission")
        if str(v4_version).strip() != win["formal_v4_version"]:
            invalid_reasons.append(f"v4_version_mismatch:{v4_version}!={win['formal_v4_version']}")
        if not comp_config_valid:
            invalid_reasons.append("competitor_config_invalid_or_degraded")
        if not effective_cutoff_aligned:
            invalid_reasons.append("cutoff_time_mismatch")

        is_qualified = len(invalid_reasons) == 0

        # Randomize A/B assignment
        bit = int(rng_bit()) if rng_bit is not None else secrets.randbelow(2)
        v4_slot = "A" if bit == 0 else "B"
        masked_v4 = _mask_submission_text(v4_raw, missing=v4_missing)
        masked_comp = _mask_submission_text(comp_raw, missing=comp_missing)
        option_a = masked_v4 if v4_slot == "A" else masked_comp
        option_b = masked_comp if v4_slot == "A" else masked_v4

        v4_sha = hashlib.sha256(v4_raw.encode("utf-8")).hexdigest()
        comp_sha = hashlib.sha256(comp_raw.encode("utf-8")).hexdigest()
        pair_digest = digest(
            {
                "window_id": window_id,
                "trade_date": td,
                "cutoff_utc": cutoff_u,
                "v4_version": v4_version,
                "v4_text_sha256": v4_sha,
                "comp_text_sha256": comp_sha,
                "v4_slot": v4_slot,
                "invalid_reasons": invalid_reasons,
            }
        )

        with advisory_file_lock(self.lock_path):
            prereq_row = self.db.execute(
                "SELECT locked_at_utc FROM v4_benchmark_prereqs WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone()
            if prereq_row is None:
                raise Invalid(f"v4_blind_prereqs_must_be_locked_before_sealing:{td}")
            if sealed_u < normalize_utc_key(str(prereq_row["locked_at_utc"])):
                raise Invalid(f"v4_blind_sealed_before_prereqs_locked:{td}")
            if normalize_utc_key(str(prereq_row["locked_at_utc"])) > cutoff_u:
                raise Invalid(f"v4_blind_prereqs_locked_after_cutoff:{td}")
            if self.db.execute(
                "SELECT 1 FROM v4_benchmark_pairs WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone():
                raise Invalid(f"v4_blind_pair_already_sealed_immutable:{td}")
            with self.db:
                self.db.execute(
                    """
                    INSERT INTO v4_benchmark_pairs (
                        window_id, trade_date, cutoff_utc, v4_version,
                        v4_missing, v4_raw_text, v4_text_sha256,
                        comp_missing, comp_raw_text, comp_text_sha256,
                        comp_config_valid, cutoff_aligned, v4_slot,
                        option_a_masked, option_b_masked,
                        is_qualified_pair, invalid_reasons_json, sealed_at_utc, pair_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window_id,
                        td,
                        cutoff_u,
                        str(v4_version),
                        1 if v4_missing else 0,
                        v4_raw,
                        v4_sha,
                        1 if comp_missing else 0,
                        comp_raw,
                        comp_sha,
                        1 if comp_config_valid else 0,
                        1 if effective_cutoff_aligned else 0,
                        v4_slot,
                        option_a,
                        option_b,
                        1 if is_qualified else 0,
                        json.dumps(invalid_reasons, ensure_ascii=False),
                        sealed_u,
                        pair_digest,
                    ),
                )

        # IMPORTANT: Return BLIND packet WITHOUT revealing v4_slot or which system missed (P1-14)!
        return {
            "window_id": window_id,
            "trade_date": td,
            "cutoff_utc": cutoff_u,
            "is_qualified_pair": is_qualified,
            "invalid_reasons": _blind_anonymize_invalid_reasons(invalid_reasons),
            "pair_digest": pair_digest,
            "blind_status": "SEALED_HIDDEN",
            "option_A": option_a,
            "option_B": option_b,
            "scoring_dimensions": dict(CANONICAL_WEIGHTS),
        }

    def record_blind_scores(
        self,
        *,
        window_id: str,
        trade_date: str,
        scores_a: Mapping[str, Any],
        scores_b: Mapping[str, Any],
        summary_seconds_a: float,
        brief_minutes_a: float,
        summary_seconds_b: float,
        brief_minutes_b: float,
        scored_at_utc: str,
    ) -> dict[str, Any]:
        """Lock immutable subjective blind scores, compute exact Fraction utility & unblind A/B identity."""
        win = self._get_window(window_id)
        td = _parse_iso_date(trade_date, "trade_date")
        scored_u = normalize_utc_key(scored_at_utc)
        for val_name, num_v in (
            ("summary_seconds_a", summary_seconds_a),
            ("brief_minutes_a", brief_minutes_a),
            ("summary_seconds_b", summary_seconds_b),
            ("brief_minutes_b", brief_minutes_b),
        ):
            if isinstance(num_v, bool) or not isinstance(num_v, (int, float)) or float(num_v) < 0:
                raise Invalid(f"v4_blind_invalid_timing:{val_name}")

        with advisory_file_lock(self.lock_path):
            pair = self.db.execute(
                "SELECT * FROM v4_benchmark_pairs WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone()
            if pair is None:
                raise Invalid(f"v4_blind_pair_not_sealed:{td}")
            if scored_u < normalize_utc_key(str(pair["sealed_at_utc"])):
                raise Invalid(f"v4_blind_scored_before_sealed:{td}")
            if self.db.execute(
                "SELECT 1 FROM v4_benchmark_subjective_scores WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone():
                raise Invalid(f"v4_blind_subjective_scores_immutable:{td}")

            v4_slot = str(pair["v4_slot"])
            v4_missing = bool(int(pair["v4_missing"]))
            comp_missing = bool(int(pair["comp_missing"]))

            calc = compute_blind_pair_utility(
                scores_a=scores_a,
                scores_b=scores_b,
                v4_slot=v4_slot,
                v4_missing=v4_missing,
                comp_missing=comp_missing,
                weights=win["weights"],
            )
            score_digest = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "scores_a": dict(scores_a),
                    "scores_b": dict(scores_b),
                    "option_a_summary_seconds": float(summary_seconds_a),
                    "option_a_brief_minutes": float(brief_minutes_a),
                    "option_b_summary_seconds": float(summary_seconds_b),
                    "option_b_brief_minutes": float(brief_minutes_b),
                    "v4_utility_exact": calc["v4_utility_exact"],
                    "comp_utility_exact": calc["comp_utility_exact"],
                    "scored_at_utc": scored_u,
                }
            )
            with self.db:
                self.db.execute(
                    """
                    INSERT INTO v4_benchmark_subjective_scores (
                        window_id, trade_date, option_a_scores_json, option_b_scores_json,
                        option_a_summary_seconds, option_a_brief_minutes,
                        option_b_summary_seconds, option_b_brief_minutes,
                        v4_utility_exact, comp_utility_exact, v4_won,
                        shared_na_dimensions_json, scored_at_utc, score_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window_id,
                        td,
                        json.dumps(dict(scores_a), ensure_ascii=False, sort_keys=True),
                        json.dumps(dict(scores_b), ensure_ascii=False, sort_keys=True),
                        float(summary_seconds_a),
                        float(brief_minutes_a),
                        float(summary_seconds_b),
                        float(brief_minutes_b),
                        calc["v4_utility_exact"],
                        calc["comp_utility_exact"],
                        1 if calc["v4_won"] else 0,
                        json.dumps(calc["shared_na_dimensions"], ensure_ascii=False),
                        scored_u,
                        score_digest,
                    ),
                )

        # Unblind ONLY after subjective scores are immutably locked!
        return {
            "window_id": window_id,
            "trade_date": td,
            "blind_status": "UNBLINDED",
            "v4_slot": v4_slot,
            "competitor_slot": "B" if v4_slot == "A" else "A",
            "v4_utility_exact": calc["v4_utility_exact"],
            "comp_utility_exact": calc["comp_utility_exact"],
            "v4_utility_display": calc["v4_utility_display"],
            "comp_utility_display": calc["comp_utility_display"],
            "v4_won": calc["v4_won"],
            "shared_na_dimensions": calc["shared_na_dimensions"],
            "score_digest": score_digest,
        }

    def record_objective_audit(
        self,
        *,
        window_id: str,
        trade_date: str,
        v4_unique_delta_keys: Sequence[str],
        v4_major_fact_errors: int,
        v4_duplicate_items: int,
        v4_total_delivered_items: int,
        v4_covered_ref_events: int,
        ref_events_total: int,
        v4_traceable_facts: int,
        v4_total_important_facts: int,
        v4_invalidation_covered_judgments: int,
        v4_total_verifiable_judgments: int,
        audited_at_utc: str,
        notes: str = "",
    ) -> dict[str, Any]:
        """Record post-unblinding objective verification separately from immutable subjective scores."""
        self._get_window(window_id)
        td = _parse_iso_date(trade_date, "trade_date")
        audited_u = normalize_utc_key(audited_at_utc)

        ints = (
            v4_major_fact_errors,
            v4_duplicate_items,
            v4_total_delivered_items,
            v4_covered_ref_events,
            ref_events_total,
            v4_traceable_facts,
            v4_total_important_facts,
            v4_invalidation_covered_judgments,
            v4_total_verifiable_judgments,
        )
        if any(type(v) is not int or v < 0 for v in ints):
            raise Invalid("v4_blind_objective_counts_must_be_nonnegative_ints")
        if v4_duplicate_items > v4_total_delivered_items:
            raise Invalid("v4_blind_duplicate_exceeds_total_items")
        if v4_covered_ref_events > ref_events_total:
            raise Invalid("v4_blind_covered_exceeds_ref_events")
        if v4_traceable_facts > v4_total_important_facts:
            raise Invalid("v4_blind_traceable_exceeds_important_facts")
        if v4_invalidation_covered_judgments > v4_total_verifiable_judgments:
            raise Invalid("v4_blind_invalidation_exceeds_verifiable_judgments")

        unique_keys = sorted({str(k).strip() for k in v4_unique_delta_keys if str(k).strip()})
        safety_triggered = v4_major_fact_errors > 0

        with advisory_file_lock(self.lock_path):
            score_row = self.db.execute(
                "SELECT scored_at_utc FROM v4_benchmark_subjective_scores WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone()
            if score_row is None:
                raise Invalid(f"v4_blind_must_lock_subjective_scores_before_objective_audit:{td}")
            if audited_u < normalize_utc_key(str(score_row["scored_at_utc"])):
                raise Invalid(f"v4_blind_audited_before_scored:{td}")
            if self.db.execute(
                "SELECT 1 FROM v4_benchmark_objective_audits WHERE window_id = ? AND trade_date = ?", (window_id, td)
            ).fetchone():
                raise Invalid(f"v4_blind_objective_audit_already_locked_immutable:{td}")

            # P1-12: Verify ref_events_total matches pre-locked prerequisite reference events with known_before_cutoff=True!
            prereq = self.db.execute(
                "SELECT reference_events_json FROM v4_benchmark_prereqs WHERE window_id = ? AND trade_date = ?",
                (window_id, td),
            ).fetchone()
            ref_list = json.loads(prereq["reference_events_json"]) if prereq is not None else []
            eligible_ref_cnt = sum(1 for e in ref_list if isinstance(e, Mapping) and e.get("known_before_cutoff") is True)
            if ref_events_total != eligible_ref_cnt:
                raise Invalid(f"v4_blind_ref_events_total_mismatch_eligible_prereq:{ref_events_total}!={eligible_ref_cnt}")

            audit_digest = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "unique_keys": unique_keys,
                    "v4_major_fact_errors": v4_major_fact_errors,
                    "counts": list(ints),
                    "audited_at_utc": audited_u,
                }
            )
            with self.db:
                self.db.execute(
                    """
                    INSERT INTO v4_benchmark_objective_audits (
                        window_id, trade_date, v4_unique_delta_keys_json, v4_major_fact_errors,
                        v4_duplicate_items, v4_total_delivered_items,
                        v4_covered_ref_events, ref_events_total,
                        v4_traceable_facts, v4_total_important_facts,
                        v4_invalidation_covered_judgments, v4_total_verifiable_judgments,
                        safety_review_triggered, notes, audited_at_utc, audit_digest
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window_id,
                        td,
                        json.dumps(unique_keys, ensure_ascii=False),
                        v4_major_fact_errors,
                        v4_duplicate_items,
                        v4_total_delivered_items,
                        v4_covered_ref_events,
                        ref_events_total,
                        v4_traceable_facts,
                        v4_total_important_facts,
                        v4_invalidation_covered_judgments,
                        v4_total_verifiable_judgments,
                        1 if safety_triggered else 0,
                        str(notes or ""),
                        audited_u,
                        audit_digest,
                    ),
                )

        return {
            "window_id": window_id,
            "trade_date": td,
            "v4_unique_delta_keys": unique_keys,
            "v4_major_fact_errors": v4_major_fact_errors,
            "safety_review_triggered": safety_triggered,
            "audit_digest": audit_digest,
        }

    def evaluate_window(self, window_id: str) -> dict[str, Any]:
        """Evaluate Stage 1 (8-day screening / hard stop) and Stage 2 (20-day cumulative acceptance) with full anti-tamper recomputation."""
        win = self._get_window(window_id)
        # P1-13: Recompute and verify immutable window_digest!
        expected_win_digest = digest(
            {
                "window_id": win["window_id"],
                "competitor_name": win["competitor_name"],
                "competitor_config": win["competitor_config"],
                "formal_v4_version": win["formal_v4_version"],
                "scheduled_trade_dates": win["scheduled_trade_dates"],
                "weights": win["weights"],
                "initial_themes": win["initial_themes"],
                "created_at_utc": win["created_at_utc"],
            }
        )
        if win["window_digest"] != expected_win_digest:
            raise Invalid(f"v4_blind_tampered_window_record:{window_id}")

        sched = list(win["scheduled_trade_dates"])
        stage1_dates = set(sched[:STAGE1_SCREENING_DAYS])

        prereqs = {
            str(r["trade_date"]): dict(r)
            for r in self.db.execute(
                "SELECT * FROM v4_benchmark_prereqs WHERE window_id = ? ORDER BY trade_date ASC", (window_id,)
            ).fetchall()
        }
        pairs = {
            str(r["trade_date"]): dict(r)
            for r in self.db.execute(
                "SELECT * FROM v4_benchmark_pairs WHERE window_id = ? ORDER BY trade_date ASC", (window_id,)
            ).fetchall()
        }
        scores = {
            str(r["trade_date"]): dict(r)
            for r in self.db.execute(
                "SELECT * FROM v4_benchmark_subjective_scores WHERE window_id = ? ORDER BY trade_date ASC", (window_id,)
            ).fetchall()
        }
        audits = {
            str(r["trade_date"]): dict(r)
            for r in self.db.execute(
                "SELECT * FROM v4_benchmark_objective_audits WHERE window_id = ? ORDER BY trade_date ASC", (window_id,)
            ).fetchall()
        }

        # Aggregate chronologically with P1-12 known/cutoff filtering & P1-13 full digest + raw-score recomputation!
        seen_unique_delta_keys: set[str] = set()
        s1_completed = 0
        s1_qualified = 0
        s1_invalid = 0
        s1_wins = 0
        s1_unique_delta_days = 0
        s1_major_errors = 0

        s2_completed = 0
        s2_qualified = 0
        s2_invalid = 0
        s2_wins = 0
        s2_major_errors = 0
        sum_v4_util = Fraction(0)
        sum_comp_util = Fraction(0)
        max_v4_summary_sec = 0.0
        max_v4_brief_min = 0.0
        dup_num = dup_den = 0
        cov_num = cov_den = 0
        trc_num = trc_den = 0
        inv_num = inv_den = 0

        for td in sched:
            pr = prereqs.get(td)
            p = pairs.get(td)
            sc = scores.get(td)
            au = audits.get(td)
            if p is None or sc is None or au is None:
                continue
            if pr is None:
                raise Invalid(f"v4_blind_missing_prereq_for_evaluated_day:{td}")

            # P1-13: Verify prereq_digest
            pr_known = json.loads(pr["user_known_items_json"])
            pr_refs = json.loads(pr["reference_events_json"])
            exp_pr_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "user_known_items": pr_known,
                    "reference_events": pr_refs,
                    "locked_at_utc": str(pr["locked_at_utc"]),
                }
            )
            if str(pr["prereq_digest"]) != exp_pr_dig:
                raise Invalid(f"v4_blind_tampered_prereq_record:{td}")

            # P1-11 & P1-13: Recompute pair hashes, frozen HH:MM cutoff alignment, qualification flags & pair_digest!
            v4_missing = bool(int(p["v4_missing"]))
            comp_missing = bool(int(p["comp_missing"]))
            comp_cfg_valid = bool(int(p["comp_config_valid"]))
            p_cutoff_sh = instant(str(p["cutoff_utc"])).astimezone(SHANGHAI_TZ)
            exp_h_w, exp_m_w = _parse_cutoff_hhmm(str(win["competitor_config"]["cutoff_rule"]))
            rule_time_ok = (p_cutoff_sh.date().isoformat() == td and p_cutoff_sh.hour == exp_h_w and p_cutoff_sh.minute == exp_m_w)
            cutoff_aligned = bool(int(p["cutoff_aligned"])) and rule_time_ok
            v4_sha_actual = hashlib.sha256(str(p["v4_raw_text"]).encode("utf-8")).hexdigest()
            comp_sha_actual = hashlib.sha256(str(p["comp_raw_text"]).encode("utf-8")).hexdigest()
            if v4_sha_actual != str(p["v4_text_sha256"]) or comp_sha_actual != str(p["comp_text_sha256"]):
                raise Invalid(f"v4_blind_tampered_pair_text_hash:{td}")
            recomputed_reasons: list[str] = []
            if v4_missing:
                recomputed_reasons.append("v4_missing_submission")
            if comp_missing:
                recomputed_reasons.append("competitor_missing_submission")
            if str(p["v4_version"]).strip() != win["formal_v4_version"]:
                recomputed_reasons.append(f"v4_version_mismatch:{p['v4_version']}!={win['formal_v4_version']}")
            if not comp_cfg_valid:
                recomputed_reasons.append("competitor_config_invalid_or_degraded")
            if not cutoff_aligned:
                recomputed_reasons.append("cutoff_time_mismatch")
            recomputed_qualified = len(recomputed_reasons) == 0
            stored_reasons = json.loads(p["invalid_reasons_json"])
            if stored_reasons != recomputed_reasons or bool(int(p["is_qualified_pair"])) != recomputed_qualified:
                raise Invalid(f"v4_blind_tampered_pair_qualification:{td}")
            exp_pair_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "cutoff_utc": str(p["cutoff_utc"]),
                    "v4_version": str(p["v4_version"]),
                    "v4_text_sha256": v4_sha_actual,
                    "comp_text_sha256": comp_sha_actual,
                    "v4_slot": str(p["v4_slot"]),
                    "invalid_reasons": recomputed_reasons,
                }
            )
            if str(p["pair_digest"]) != exp_pair_dig:
                raise Invalid(f"v4_blind_tampered_pair_digest:{td}")

            # P1-13: Recompute exact utility, reading timings & win status directly from raw columns & verify score_digest!
            raw_sa = json.loads(sc["option_a_scores_json"])
            raw_sb = json.loads(sc["option_b_scores_json"])
            recalc = compute_blind_pair_utility(
                scores_a=raw_sa,
                scores_b=raw_sb,
                v4_slot=str(p["v4_slot"]),
                v4_missing=v4_missing,
                comp_missing=comp_missing,
                weights=win["weights"],
            )
            if (
                recalc["v4_utility_exact"] != str(sc["v4_utility_exact"])
                or recalc["comp_utility_exact"] != str(sc["comp_utility_exact"])
                or recalc["v4_won"] != bool(int(sc["v4_won"]))
            ):
                raise Invalid(f"v4_blind_tampered_score_values:{td}")
            exp_score_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "scores_a": raw_sa,
                    "scores_b": raw_sb,
                    "option_a_summary_seconds": float(sc["option_a_summary_seconds"]),
                    "option_a_brief_minutes": float(sc["option_a_brief_minutes"]),
                    "option_b_summary_seconds": float(sc["option_b_summary_seconds"]),
                    "option_b_brief_minutes": float(sc["option_b_brief_minutes"]),
                    "v4_utility_exact": recalc["v4_utility_exact"],
                    "comp_utility_exact": recalc["comp_utility_exact"],
                    "scored_at_utc": str(sc["scored_at_utc"]),
                }
            )
            if str(sc["score_digest"]) != exp_score_dig:
                raise Invalid(f"v4_blind_tampered_score_digest:{td}")

            # P1-13: Verify audit_digest & eligible reference event denominator!
            day_keys = json.loads(au["v4_unique_delta_keys_json"])
            au_counts = [
                int(au["v4_major_fact_errors"]),
                int(au["v4_duplicate_items"]),
                int(au["v4_total_delivered_items"]),
                int(au["v4_covered_ref_events"]),
                int(au["ref_events_total"]),
                int(au["v4_traceable_facts"]),
                int(au["v4_total_important_facts"]),
                int(au["v4_invalidation_covered_judgments"]),
                int(au["v4_total_verifiable_judgments"]),
            ]
            exp_au_dig = digest(
                {
                    "window_id": window_id,
                    "trade_date": td,
                    "unique_keys": day_keys,
                    "v4_major_fact_errors": int(au["v4_major_fact_errors"]),
                    "counts": au_counts,
                    "audited_at_utc": str(au["audited_at_utc"]),
                }
            )
            if str(au["audit_digest"]) != exp_au_dig:
                raise Invalid(f"v4_blind_tampered_audit_digest:{td}")
            eligible_ref_cnt = sum(1 for e in pr_refs if isinstance(e, Mapping) and e.get("known_before_cutoff") is True)
            if int(au["ref_events_total"]) != eligible_ref_cnt:
                raise Invalid(f"v4_blind_tampered_audit_ref_denominator:{td}")

            is_q = recomputed_qualified
            v4_u = recalc["v4_utility"]
            comp_u = recalc["comp_utility"]
            won = recalc["v4_won"] and is_q
            v4_slot = str(p["v4_slot"])
            v4_sum_s = float(sc["option_a_summary_seconds"] if v4_slot == "A" else sc["option_b_summary_seconds"])
            v4_brf_m = float(sc["option_a_brief_minutes"] if v4_slot == "A" else sc["option_b_brief_minutes"])

            # P1-12: Exclude cumulative user pre-reading known items & post-cutoff reference events, AND normalize case across days!
            known_norm = {str(x).strip().lower() for x in pr_known if str(x).strip()}
            seen_unique_delta_keys.update(known_norm)
            post_cutoff_keys = {
                str(e.get("event_key") or "").strip().lower()
                for e in pr_refs
                if isinstance(e, Mapping) and e.get("known_before_cutoff") is not True
            }
            new_keys_norm: list[str] = []
            for k in day_keys:
                kn = str(k).strip().lower()
                if not kn or kn in seen_unique_delta_keys or kn in post_cutoff_keys:
                    continue
                if kn not in new_keys_norm:
                    new_keys_norm.append(kn)
            has_new_unique_delta = bool(new_keys_norm) and is_q
            if is_q:
                seen_unique_delta_keys.update(new_keys_norm)

            m_err = int(au["v4_major_fact_errors"])

            if td in stage1_dates:
                s1_completed += 1
                if is_q:
                    s1_qualified += 1
                else:
                    s1_invalid += 1
                if won:
                    s1_wins += 1
                if has_new_unique_delta:
                    s1_unique_delta_days += 1
                s1_major_errors += m_err

            s2_completed += 1
            if is_q:
                s2_qualified += 1
            else:
                s2_invalid += 1
            if won:
                s2_wins += 1
            s2_major_errors += m_err
            sum_v4_util += v4_u
            sum_comp_util += comp_u
            max_v4_summary_sec = max(max_v4_summary_sec, v4_sum_s)
            max_v4_brief_min = max(max_v4_brief_min, v4_brf_m)
            dup_num += int(au["v4_duplicate_items"])
            dup_den += int(au["v4_total_delivered_items"])
            cov_num += int(au["v4_covered_ref_events"])
            cov_den += int(au["ref_events_total"])
            trc_num += int(au["v4_traceable_facts"])
            trc_den += int(au["v4_total_important_facts"])
            inv_num += int(au["v4_invalidation_covered_judgments"])
            inv_den += int(au["v4_total_verifiable_judgments"])

        # Stage 1 Decision (8-day screening & hard stop)
        if s1_major_errors > 0 and s1_completed < STAGE1_SCREENING_DAYS:
            stage1_status = "SAFETY_REVIEW_REQUIRED"
        elif s1_completed < STAGE1_SCREENING_DAYS:
            stage1_status = "IN_PROGRESS"
        elif s1_wins <= STAGE1_HARD_STOP_MAX_WIN_DAYS:
            stage1_status = "HARD_STOP"
        elif (
            s1_qualified == STAGE1_SCREENING_DAYS
            and s1_invalid == 0
            and s1_wins >= STAGE1_MIN_WIN_DAYS
            and s1_unique_delta_days >= STAGE1_MIN_UNIQUE_DELTA_DAYS
            and s1_major_errors == 0
        ):
            stage1_status = "STAGE1_PASS"
        else:
            stage1_status = "PAUSE_AND_DIAGNOSE"

        # Stage 2 Decision (20-day cumulative acceptance with Stage 1 prerequisite & indeterminate guard — P1-10!)
        indeterminate_reasons: list[str] = []
        failed_gates: list[str] = []

        rel_lift: Fraction | None = None
        if sum_comp_util > 0:
            rel_lift = (sum_v4_util - sum_comp_util) / sum_comp_util
        elif s2_completed > 0:
            indeterminate_reasons.append("zero_baseline_competitor_utility_sum")

        repeat_rate = Fraction(dup_num, dup_den) if dup_den > 0 else None
        event_recall = Fraction(cov_num, cov_den) if cov_den > 0 else None
        traceability = Fraction(trc_num, trc_den) if trc_den > 0 else None
        invalidation_cov = Fraction(inv_num, inv_den) if inv_den > 0 else None

        if s2_completed < STAGE2_ACCEPTANCE_DAYS:
            stage2_status = "IN_PROGRESS"
        else:
            if s2_invalid > 0 or s2_qualified != STAGE2_ACCEPTANCE_DAYS:
                indeterminate_reasons.append(f"invalid_or_incomplete_pairs:{s2_qualified}/{STAGE2_ACCEPTANCE_DAYS}")
            if dup_den == 0:
                indeterminate_reasons.append("empty_denominator:repeat_rate")
            if cov_den == 0:
                indeterminate_reasons.append("empty_denominator:event_recall")
            if trc_den == 0:
                indeterminate_reasons.append("empty_denominator:fact_traceability")
            if inv_den == 0:
                indeterminate_reasons.append("empty_denominator:invalidation_coverage")

            if indeterminate_reasons:
                stage2_status = "INDETERMINATE"
            else:
                assert rel_lift is not None and repeat_rate is not None and event_recall is not None
                assert traceability is not None and invalidation_cov is not None
                # P1-10: Stage 2 CANNOT pass if Stage 1 did not pass (e.g. HARD_STOP / PAUSE_AND_DIAGNOSE)!
                if stage1_status != "STAGE1_PASS":
                    failed_gates.append(f"stage1_not_passed:{stage1_status}")
                if rel_lift < STAGE2_MIN_RELATIVE_LIFT:
                    failed_gates.append(f"relative_lift<{STAGE2_MIN_RELATIVE_LIFT}")
                if max_v4_summary_sec > STAGE2_MAX_SUMMARY_SECONDS:
                    failed_gates.append(f"max_summary_seconds>{STAGE2_MAX_SUMMARY_SECONDS}")
                if max_v4_brief_min > STAGE2_MAX_BRIEF_MINUTES:
                    failed_gates.append(f"max_brief_minutes>{STAGE2_MAX_BRIEF_MINUTES}")
                if repeat_rate > STAGE2_MAX_REPEAT_RATE:
                    failed_gates.append(f"repeat_rate>{STAGE2_MAX_REPEAT_RATE}")
                if event_recall < STAGE2_MIN_EVENT_RECALL:
                    failed_gates.append(f"event_recall<{STAGE2_MIN_EVENT_RECALL}")
                if traceability < STAGE2_MIN_TRACEABILITY:
                    failed_gates.append("fact_traceability<100%")
                if invalidation_cov < STAGE2_MIN_INVALIDATION_COV:
                    failed_gates.append("invalidation_coverage<100%")
                if s2_major_errors > 0:
                    failed_gates.append(f"major_fact_errors={s2_major_errors}")

                stage2_status = "STAGE2_PASS" if not failed_gates else "STAGE2_FAIL"

        return {
            "window_id": window_id,
            "competitor_name": win["competitor_name"],
            "formal_v4_version": win["formal_v4_version"],
            "stage1": {
                "status": stage1_status,
                "completed_days": s1_completed,
                "qualified_pairs": s1_qualified,
                "invalid_pairs": s1_invalid,
                "win_days": s1_wins,
                "unique_delta_days": s1_unique_delta_days,
                "major_fact_errors": s1_major_errors,
            },
            "stage2": {
                "status": stage2_status,
                "completed_days": s2_completed,
                "qualified_pairs": s2_qualified,
                "invalid_pairs": s2_invalid,
                "win_days": s2_wins,
                "major_fact_errors": s2_major_errors,
                "v4_utility_sum_exact": _frac_str(sum_v4_util),
                "comp_utility_sum_exact": _frac_str(sum_comp_util),
                "relative_lift_exact": _frac_str(rel_lift) if rel_lift is not None else None,
                "relative_lift_display": _frac_q4(rel_lift) if rel_lift is not None else None,
                "max_v4_summary_seconds": max_v4_summary_sec,
                "max_v4_brief_minutes": max_v4_brief_min,
                "repeat_rate": {"num": dup_num, "den": dup_den, "exact": _frac_str(repeat_rate) if repeat_rate is not None else None},
                "event_recall": {"num": cov_num, "den": cov_den, "exact": _frac_str(event_recall) if event_recall is not None else None},
                "fact_traceability": {"num": trc_num, "den": trc_den, "exact": _frac_str(traceability) if traceability is not None else None},
                "invalidation_coverage": {"num": inv_num, "den": inv_den, "exact": _frac_str(invalidation_cov) if invalidation_cov is not None else None},
                "indeterminate_reasons": indeterminate_reasons,
                "failed_gates": failed_gates,
            },
        }
