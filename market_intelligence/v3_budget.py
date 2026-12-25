"""V3 Stage 5a unified 3-LLM budget orchestration, shadow isolation, and bounded DeepSeek transport."""

from __future__ import annotations

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from typing import Any, Callable, Mapping, Sequence

from .gemini_brief import (
    DEEPSEEK_HOST,
    DEEPSEEK_MAX_OUTPUT_TOKENS,
    DEEPSEEK_PATH,
    DEFAULT_DEEPSEEK_MODEL,
    MAX_RESPONSE_BYTES,
    _DEEPSEEK_MODEL_RE,
    _LIVE_TOKEN as _GEMINI_LIVE_TOKEN,
    _deepseek_https_transport,
    _gemini_https_transport,
    _guard_key,
    _provider_https_transport,
    _unbilled_failure,
    _usage_counts,
)
from .models import Invalid, canonical, digest, text
from .v2_event_ingest import SHANGHAI_TZ
from .v3_event_resolution import (
    ALLOWED_V3_LLM_ROLES,
    APPLICATION_ID as BUDGET_APPLICATION_ID,
    DEFAULT_MAX_CALLS_PER_DAY,
    MAX_TOTAL_POSTS_PER_RUN,
    ROLE_SEQUENCE,
    V3BudgetDenied,
    V3RoleBudgetStore,
    _collect_inprocess_env_secrets,
)
from .v3_market_store import ALLOWED_RECORD_KINDS
from .v3_outbound import scan_v3_outbound_payload
from .v3_transport import assert_non_ci_network_allowed, guard_secret_reflection, resolve_v3_env_secrets

TransportFn = Callable[[dict[str, Any]], tuple[int, Mapping[str, str], bytes]]


class V3ModelResponseError(Invalid):
    """Carries HTTP 200 envelope usage/finish_reason so billed validation failures don't trip unknown_usage."""

    def __init__(
        self,
        code: str,
        *,
        usage: dict[str, Any] | None = None,
        finish_reason: str | None = None,
    ):
        super().__init__(code)
        self.usage = usage
        self.finish_reason = finish_reason


def validate_deepseek_model(model: str | None) -> str:
    val = model if model is not None else os.environ.get("DEEPSEEK_MODEL", DEFAULT_DEEPSEEK_MODEL)
    if type(val) is not str or not _DEEPSEEK_MODEL_RE.fullmatch(val):
        raise Invalid("invalid_deepseek_model")
    return val


def _inspect_sibling_budget_kinds(cand: Path) -> set[str] | None:
    """Return record_kinds if `cand` is a V3B1 budget SQLite DB, or None if it belongs to another store."""
    try:
        with closing(sqlite3.connect(cand.as_uri() + "?mode=ro", uri=True)) as conn:
            app_id = int(conn.execute("PRAGMA application_id").fetchone()[0])
            if app_id != BUDGET_APPLICATION_ID:
                return None
            rows = conn.execute("SELECT DISTINCT record_kind FROM v3_budget_runs").fetchall()
            return {str(r[0]) for r in rows}
    except sqlite3.Error:
        if cand.name.startswith("v3_budget"):
            raise V3BudgetDenied("unreadable_sibling_budget_db_in_directory")
        return None


def validate_shadow_budget_isolation(
    budget_db_path: str | Path | None,
    *,
    record_kind: str,
    formal_budget_db_path: str | Path | None = None,
    shadow_with_llm: bool = False,
) -> dict[str, Any]:
    """Defense 7: shadow defaults to 0 POST; opt-in --shadow-with-llm MUST use an isolated parent directory."""
    if record_kind not in ALLOWED_RECORD_KINDS:
        raise Invalid(f"invalid_record_kind:{record_kind}")
    if type(shadow_with_llm) is not bool:
        raise Invalid("shadow_with_llm_must_be_bool")

    if record_kind == "shadow" and not shadow_with_llm:
        return {
            "zero_post_shadow": True,
            "budget_path": None,
            "isolated_directory": True,
        }

    if budget_db_path is None:
        raise V3BudgetDenied("budget_db_path_required_when_llm_enabled")

    resolved_target = Path(budget_db_path).resolve()
    parent_dir = resolved_target.parent
    if record_kind == "shadow":
        if resolved_target.name == "v3_budget.sqlite3":
            raise V3BudgetDenied("shadow_budget_cannot_use_formal_filename")
        if formal_budget_db_path is not None:
            resolved_formal = Path(formal_budget_db_path).resolve()
            if resolved_target == resolved_formal or resolved_target.parent == resolved_formal.parent:
                raise V3BudgetDenied("shadow_budget_must_use_separate_directory")

        if parent_dir.is_dir():
            for cand in sorted(parent_dir.glob("*.sqlite3")):
                if not cand.is_file():
                    continue
                if cand.name == "v3_budget.sqlite3" and cand.resolve() != resolved_target:
                    raise V3BudgetDenied("shadow_budget_shares_directory_with_formal_budget")
                kinds = _inspect_sibling_budget_kinds(cand)
                if kinds is None:
                    continue
                if any(k != "shadow" for k in kinds):
                    raise V3BudgetDenied("shadow_budget_shares_directory_with_non_shadow")
                if cand.resolve() != resolved_target and not kinds and "shadow" not in cand.name.lower():
                    raise V3BudgetDenied("shadow_budget_shares_directory_with_non_shadow")
    else:
        # Bidirectional Defense 7: non-shadow (formal/replay/drill) runs must NEVER share a dir with shadow budgets
        if parent_dir.is_dir():
            for cand in sorted(parent_dir.glob("*.sqlite3")):
                if cand.resolve() == resolved_target or not cand.is_file():
                    continue
                if cand.name.startswith("v3_budget") and "shadow" in cand.name.lower():
                    raise V3BudgetDenied("non_shadow_budget_shares_directory_with_shadow_budget")
                kinds = _inspect_sibling_budget_kinds(cand)
                if kinds is None:
                    continue
                if "shadow" in kinds or (not kinds and "shadow" in cand.name.lower()):
                    raise V3BudgetDenied("non_shadow_budget_shares_directory_with_shadow_budget")

    return {
        "zero_post_shadow": False,
        "budget_path": resolved_target,
        "isolated_directory": True,
    }


def resolve_deepseek_transport(
    *,
    transport: TransportFn | None,
    allow_network: bool,
) -> tuple[TransportFn, list[str], str | None, str]:
    """Return `(send_fn, active_secrets, api_key, transport_mode)` with strict CI fail-closed guard."""
    if type(allow_network) is not bool:
        raise Invalid("allow_network_must_be_bool")
    if transport is None:
        if allow_network is not True:
            raise Invalid("network_opt_in_required")
        assert_non_ci_network_allowed()
        secrets_map = resolve_v3_env_secrets(require_deepseek=True)
        api_key = secrets_map["DEEPSEEK_API_KEY"]
        active_secrets = list(secrets_map.values())
        return (
            lambda req: _deepseek_https_transport(req, _token=_GEMINI_LIVE_TOKEN, api_key=api_key),
            active_secrets,
            api_key,
            "live_deepseek",
        )
    if not callable(transport) or transport in (
        _gemini_https_transport,
        _deepseek_https_transport,
        _provider_https_transport,
    ):
        raise Invalid("direct_live_transport_forbidden")
    return transport, _collect_inprocess_env_secrets(), None, "injected_transport"


def build_deepseek_json_request(
    *,
    model: str,
    system_prompt: str,
    user_payload: Mapping[str, Any],
    temperature: float = 0.1,
    active_secrets: Sequence[str] = (),
    api_key: str | None = None,
    forbidden_tokens: Sequence[str] = (),
    allowed_event_ids: Sequence[str] = (),
) -> dict[str, Any]:
    """Scan user payload and build bounded DeepSeek JSON-object POST request."""
    scan_v3_outbound_payload(
        user_payload,
        active_secrets=active_secrets,
        forbidden_tokens=forbidden_tokens,
        allowed_event_ids=allowed_event_ids,
    )
    user_json = json.dumps(user_payload, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    body_obj = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_json},
        ],
        "temperature": temperature,
        "max_tokens": DEEPSEEK_MAX_OUTPUT_TOKENS,
        "response_format": {"type": "json_object"},
    }
    body_bytes = json.dumps(body_obj, ensure_ascii=False, allow_nan=False).encode("utf-8")
    guard_secret_reflection(body_bytes, active_secrets)
    if api_key:
        _guard_key(body_bytes, api_key)
    return {
        "method": "POST",
        "host": DEEPSEEK_HOST,
        "path": DEEPSEEK_PATH,
        "headers": {"Content-Type": "application/json"},
        "body": body_bytes,
    }


class V3BudgetedSession:
    """Thin upfront 3-role budget lifecycle wrapper over V3RoleBudgetStore."""

    def __init__(
        self,
        *,
        budget_store: V3RoleBudgetStore,
        run_id: str,
        model: str,
        record_kind: str = "formal",
        max_calls_per_day: int = DEFAULT_MAX_CALLS_PER_DAY,
    ) -> None:
        if record_kind not in ALLOWED_RECORD_KINDS:
            raise Invalid(f"invalid_record_kind:{record_kind}")
        self.store = budget_store
        self.run_id = text(run_id, "run_id", 120).strip()
        self.model = validate_deepseek_model(model)
        self.record_kind = record_kind
        self.max_calls_per_day = int(max_calls_per_day)
        self.reserved = False
        self.finalized = False
        self.final_status: str | None = None
        self.day: str | None = None
        self.role0_executed = False
        self.role0_skipped_zero_post = False
        self.role0_skip_reason: str | None = None
        self.role_outcomes: dict[str, dict[str, Any]] = {}

    @property
    def full_three_role_eligible(self) -> bool:
        """True only when all 3 roles actually completed live/real invocations without zero-POST skips."""
        return (
            self.reserved
            and self.role0_executed
            and not self.role0_skipped_zero_post
            and self.role_outcomes.get("role1_analyst_llm", {}).get("status") == "completed"
            and self.role_outcomes.get("role2_risk_reviewer_llm", {}).get("status") == "completed"
            and self.final_status == "completed"
        )

    def reserve_three_roles(self, *, input_digest: str) -> dict[str, Any]:
        if self.reserved:
            raise V3BudgetDenied("session_already_reserved")
        res = self.store.reserve_run_upfront(
            run_id=self.run_id,
            day=None,
            model=self.model,
            input_digest=input_digest,
            roles=ROLE_SEQUENCE,
            record_kind=self.record_kind,
            max_calls_per_day=self.max_calls_per_day,
        )
        self.reserved = True
        self.day = str(res["day"])
        return res

    def mark_role0_skipped_zero_post(self, reason: str = "no_pending_events") -> dict[str, Any]:
        if not self.reserved:
            raise V3BudgetDenied("session_not_reserved")
        res = self.store.mark_role_skipped_zero_post(
            run_id=self.run_id,
            role="role0_event_triage_llm",
            reason=reason,
        )
        self.role0_executed = False
        self.role0_skipped_zero_post = True
        self.role0_skip_reason = str(res["reason"])
        self.role_outcomes["role0_event_triage_llm"] = {
            "status": "skipped_zero_post",
            "reason": res["reason"],
            "attempts": 0,
        }
        return res

    def record_role0_completed(self, *, status: str, reason: str = "ok") -> None:
        self.role0_executed = True
        self.role0_skipped_zero_post = False
        self.role_outcomes["role0_event_triage_llm"] = {
            "status": status,
            "reason": reason,
        }

    def execute_role_call(
        self,
        *,
        role: str,
        request_spec: Mapping[str, Any],
        parse_and_validate: Callable[[bytes], tuple[dict[str, Any], dict[str, Any] | None, str | None]],
        send_fn: TransportFn,
        active_secrets: Sequence[str] = (),
    ) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        """Execute one role with <= 1 retry (<= 2 total attempts) and immediate unknown_usage circuit break."""
        if role not in ALLOWED_V3_LLM_ROLES:
            raise Invalid(f"invalid_model_role:{role}")
        if not self.reserved:
            raise V3BudgetDenied("session_not_reserved")

        last_err: str | None = None
        attempts_tried = 0
        for attempt in (1, 2):
            try:
                claimed = self.store.claim_attempt(
                    run_id=self.run_id,
                    role=role,
                    attempt=attempt,
                    max_calls_per_day=self.max_calls_per_day,
                )
            except V3BudgetDenied as exc:
                last_err = exc.args[0] if exc.args else "budget_claim_denied"
                break
            attempts_tried = attempt

            dispatch_day = self.store.clock().astimezone(SHANGHAI_TZ).date().isoformat()
            if dispatch_day != claimed["day"]:
                last_err = "budget_day_rollover_before_dispatch"
                self.store.settle_attempt(
                    run_id=self.run_id,
                    role=role,
                    attempt=attempt,
                    status="failed_unbilled",
                    usage=None,
                    reason=last_err,
                )
                self.finalize("aborted_circuit_open")
                break

            try:
                status_code, resp_headers, raw_body = send_fn(dict(request_spec))
                guard_secret_reflection(resp_headers, active_secrets)
                guard_secret_reflection(raw_body, active_secrets)
                if type(status_code) is not int:
                    raise Invalid("invalid_http_status")
                if status_code != 200:
                    raise Invalid(f"http_status_{status_code}")
                if not isinstance(raw_body, bytes) or len(raw_body) > MAX_RESPONSE_BYTES:
                    raise Invalid("invalid_response_size")

                parsed, usage, finish_reason = parse_and_validate(raw_body)
                guard_secret_reflection(parsed, active_secrets)
                settled = self.store.settle_attempt(
                    run_id=self.run_id,
                    role=role,
                    attempt=attempt,
                    status="completed",
                    usage=usage,
                    finish_reason=finish_reason,
                    reason="ok",
                )
                if settled["status"] == "unknown_usage":
                    last_err = "unknown_model_usage"
                    self.finalized = True
                    self.final_status = "aborted_circuit_open"
                    break
                if settled.get("day_rollover_aborted"):
                    last_err = "budget_day_rollover_aborted"
                    self.finalized = True
                    self.final_status = "aborted_circuit_open"
                    break

                outcome = {
                    "status": "completed",
                    "attempts": attempts_tried,
                    "finish_reason": finish_reason,
                    "usage": usage,
                }
                self.role_outcomes[role] = outcome
                return parsed, outcome

            except Invalid as exc:
                code = exc.args[0] if exc.args else f"{role}_error"
                last_err = str(code)
                if _unbilled_failure(last_err):
                    self.store.settle_attempt(
                        run_id=self.run_id,
                        role=role,
                        attempt=attempt,
                        status="failed_unbilled",
                        usage=None,
                        reason=last_err,
                    )
                elif isinstance(exc, V3ModelResponseError) and _usage_counts(exc.usage, provider="deepseek") is not None:
                    self.store.settle_attempt(
                        run_id=self.run_id,
                        role=role,
                        attempt=attempt,
                        status="failed_known_usage",
                        usage=exc.usage,
                        finish_reason=exc.finish_reason,
                        reason=last_err,
                    )
                else:
                    self.store.settle_attempt(
                        run_id=self.run_id,
                        role=role,
                        attempt=attempt,
                        status="unknown_usage",
                        usage=None,
                        reason=last_err,
                    )
                    self.finalized = True
                    self.final_status = "aborted_circuit_open"
                    break
            except Exception as exc:
                last_err = f"unexpected_role_error:{type(exc).__name__}"
                self.store.settle_attempt(
                    run_id=self.run_id,
                    role=role,
                    attempt=attempt,
                    status="unknown_usage",
                    usage=None,
                    reason=last_err,
                )
                self.finalized = True
                self.final_status = "aborted_circuit_open"
                break

        outcome = {
            "status": "failed",
            "attempts": attempts_tried,
            "reason": last_err or "role_call_failed",
        }
        self.role_outcomes[role] = outcome
        return None, outcome

    def finalize(self, final_status: str) -> None:
        if not self.reserved:
            self.final_status = final_status
            self.finalized = True
            return
        if self.finalized and self.final_status == final_status:
            return
        self.store.finalize_run(run_id=self.run_id, final_status=final_status)
        self.final_status = final_status
        self.finalized = True

    def summary(self) -> dict[str, Any]:
        posts_claimed = 0
        db_status = self.final_status
        if self.reserved:
            row = self.store.db.execute(
                "SELECT posts_claimed, status FROM v3_budget_runs WHERE run_id = ?",
                (self.run_id,),
            ).fetchone()
            if row is not None:
                posts_claimed = int(row["posts_claimed"])
                db_status = str(row["status"])
        return {
            "run_id": self.run_id,
            "record_kind": self.record_kind,
            "day": self.day,
            "model": self.model,
            "reserved": self.reserved,
            "posts_claimed": posts_claimed,
            "max_total_posts": MAX_TOTAL_POSTS_PER_RUN,
            "max_calls_per_day": self.max_calls_per_day,
            "role0_executed": self.role0_executed,
            "role0_skipped_zero_post": self.role0_skipped_zero_post,
            "role0_skip_reason": self.role0_skip_reason,
            "full_three_role_eligible": self.full_three_role_eligible,
            "final_status": db_status,
            "roles": dict(self.role_outcomes),
        }


__all__ = [
    "ALLOWED_V3_LLM_ROLES",
    "DEFAULT_MAX_CALLS_PER_DAY",
    "MAX_TOTAL_POSTS_PER_RUN",
    "ROLE_SEQUENCE",
    "V3BudgetDenied",
    "V3BudgetedSession",
    "V3ModelResponseError",
    "V3RoleBudgetStore",
    "build_deepseek_json_request",
    "resolve_deepseek_transport",
    "validate_deepseek_model",
    "validate_shadow_budget_isolation",
]
