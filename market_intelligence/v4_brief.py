"""V4 Layer 1 same-snapshot three-layer renderer, atomic immutable publisher & M3 correction addendum."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Mapping, Sequence

from .models import Invalid, digest
from .store import external_path
from .v2_contracts import load_v2_taxonomy
from .v3_transport import advisory_file_lock, normalize_utc_key
from .v4_brief_guard import MAX_QUICK_SUMMARY_PROSE_CHARS, _STOCK_CODE_RE, guard_v4_brief_bundle
from .v4_snapshot import (
    evaluate_license_permissions,
    recompute_snapshot_identity,
    v4_paths,
    validate_record_kind,
)

_LEADING_STOCK_SHELL_RE = re.compile(r"^\s*[\[\【]\s*(?:00|30|60|68|83|87|43|92)\d{4}\s+([^\[\]\【\】]{1,24})\s*[\]\】]\s*")
_INLINE_STOCK_CODE_RE = re.compile(r"(?<![0-9A-Za-z])(?:00|30|60|68|83|87|43|92)\d{4}(?![0-9A-Za-z])")
_SOURCE_PREFIX_NOISE_RE = re.compile(
    r"^(?:(?:据|来源(?:于)?[:：]?)\s*(?:新浪财经|东方财富(?:网)?|同花顺|华尔街见闻|巨潮资讯(?:网)?|财联社)\s*(?:报道|讯|消息)?[，,：:\s]*|(?:新浪财经|东方财富网|华尔街见闻|财联社|巨潮资讯网)(?:讯|报道|快讯)[，,：:\s]*)",
    re.IGNORECASE,
)

_DELTA_LABELS_ZH: dict[str, str] = {
    "added": "新增",
    "strengthened": "强化",
    "weakened": "弱化",
    "reversed": "反转",
    "realized": "兑现",
    "delayed": "延期",
    "cancelled": "取消",
    "revised": "修订",
}

_GRADE_LABELS_ZH: dict[str, str] = {
    "verified_fact": "已核实事实",
    "strong_evidence": "强证据",
    "reasonable_inference": "合理推测",
    "pending_verification": "待核实关联",
    "unknown_cause": "原因未知",
    "verifiable_hypothesis": "可验证推演",
}

_EXTREME_LABELS_ZH: dict[str, str] = {
    "panic": "恐慌",
    "overheated": "过热",
    "liquidity_anomaly": "流动性异常/高集中拥挤",
}


_STATUS_LABELS_ZH: dict[str, str] = {
    "confirmed": "已确认",
    "upcoming": "待发生",
    "rescheduled": "已延期",
    "cancelled": "已取消",
    "needs_verification": "待核验",
    "expired_unverified": "到期未核实",
}


def _fmt_metric_or_gap_zh(val: Any, status_code: Any = None) -> str:
    if val is not None:
        return str(val)
    st = str(status_code or "insufficient_history")
    m = re.match(r"^insufficient_history\((\d+)/(\d+)\)$", st)
    if m:
        return f"历史不足({m.group(1)}/{m.group(2)}日)"
    if st == "insufficient_history":
        return "历史不足"
    if st == "calendar_gap":
        return "日历缺口停算"
    if st == "zero_std":
        return "零方差停算"
    if st == "invalid_target_trading_day":
        return "非交易日停算"
    return "暂无"


def _sanitize_prose_text(raw: str) -> str:
    """Preserve verified company entity names while stripping unslotted 6-digit stock codes and media prefix noise."""
    s = str(raw or "").strip()
    s = _LEADING_STOCK_SHELL_RE.sub(r"\1：", s)
    s = _SOURCE_PREFIX_NOISE_RE.sub("", s)
    s = _INLINE_STOCK_CODE_RE.sub("", s)
    s = re.sub(r"\s{2,}", " ", s).strip()
    return s


def _display_permitted(
    meta: Mapping[str, Any],
    *,
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> bool:
    if bool(meta.get("has_missing_domain_license")):
        return False
    lics = meta.get("source_licenses") or []
    if not lics:
        return False
    if permission_policy is not None:
        return bool(evaluate_license_permissions(lics, "personal_display", policy=permission_policy)["allowed"])
    perms = meta.get("permissions")
    return isinstance(perms, Mapping) and perms.get("personal_display") is True


def verify_review_result_digest(review_result: Mapping[str, Any]) -> None:
    """Verify cryptographic integrity of review_result['review_digest'] (P1-09)."""
    expected = review_result.get("review_digest")
    if type(expected) is not str or not expected.strip():
        raise Invalid("v4_review_result_missing_digest")
    body = {k: v for k, v in review_result.items() if k != "review_digest"}
    actual = digest(body)
    if actual != expected:
        raise Invalid("v4_review_result_digest_tampered")


def _safe_run_dir(v4_runs_dir: Path, record_kind: str, run_id: str) -> Path:
    rk = validate_record_kind(record_kind)
    clean_id = str(run_id or "").strip()
    if not clean_id or len(clean_id) > 120:
        raise Invalid("v4_brief_invalid_run_id")
    kind_root = (v4_runs_dir / rk).resolve()
    external_path(kind_root / ".probe")
    slug = re.sub(r"[^A-Za-z0-9._-]+", "_", clean_id).strip("._-") or "run"
    slug = slug[:40]
    suffix = hashlib.sha256(clean_id.encode("utf-8")).hexdigest()[:12]
    run_dir = (kind_root / f"{slug}_{suffix}").resolve()
    if run_dir.parent != kind_root:
        raise Invalid("v4_brief_invalid_run_dir_escape")
    external_path(run_dir / ".probe")
    return run_dir


def _exclusive_publish_immutable(dest_path: Path, payload: bytes) -> tuple[str, bool]:
    """Atomically publish an immutable file via temp+fsync+os.link; idempotent ONLY on exact byte match."""
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    expected_sha = hashlib.sha256(payload).hexdigest()
    if checked.exists():
        existing_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
        if existing_sha == expected_sha:
            return expected_sha, True
        raise Invalid(f"v4_immutable_artifact_conflict:{checked.name}")

    fd, tmp_name = tempfile.mkstemp(prefix=".v4imm_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(tmp_name, checked)
        except FileExistsError:
            existing_sha = hashlib.sha256(checked.read_bytes()).hexdigest()
            if existing_sha == expected_sha:
                return expected_sha, True
            raise Invalid(f"v4_immutable_artifact_conflict:{checked.name}") from None
    finally:
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
    if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
        raise Invalid(f"v4_artifact_hash_mismatch_after_write:{checked.name}")
    return expected_sha, False


def _atomic_write_json(dest_path: Path, obj: Mapping[str, Any]) -> str:
    checked = external_path(dest_path)
    checked.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(dict(obj), ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")
    expected_sha = hashlib.sha256(payload).hexdigest()
    fd, tmp_name = tempfile.mkstemp(prefix=".v4m_", suffix=".tmp", dir=str(checked.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, checked)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    if hashlib.sha256(checked.read_bytes()).hexdigest() != expected_sha:
        raise Invalid("v4_manifest_hash_mismatch_after_write")
    return expected_sha


def render_v4_three_layers(
    *,
    snapshot: Mapping[str, Any],
    review_result: Mapping[str, Any],
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
    controlled_watchlist_slot: Sequence[Mapping[str, Any]] = (),
    verified_security_master: Mapping[str, str] | None = None,
    correction_summaries: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Deterministically render all 3 reading layers from ONE frozen ResearchSnapshot & approved review claims.

    Guarantees:
    - Recomputes frozen snapshot identity upfront (P1-05).
    - Reconstructs mixed-source events strictly from display-permitted evidence (P1-04).
    - Validates controlled entity slot against verified_security_master (P1-07).
    - Filters correction_summaries strictly by created_at_utc <= as_of_utc (P1-05).
    - Compresses Quick Summary deterministically under the 300-char target cap (P2-01).
    """
    # P1-05: Always recompute frozen snapshot identity before rendering!
    expected_sid, expected_dig = recompute_snapshot_identity(snapshot)
    snap_id = str(snapshot.get("snapshot_id") or "")
    snap_digest = str(snapshot.get("snapshot_digest") or "")
    if snap_id != expected_sid or snap_digest != expected_dig:
        raise Invalid("v4_brief_snapshot_identity_tampered")
    if str(review_result.get("snapshot_id") or "") != snap_id or str(review_result.get("snapshot_digest") or "") != snap_digest:
        raise Invalid("v4_brief_review_snapshot_mismatch")

    td = str(snapshot["trade_date"])
    as_of = normalize_utc_key(str(snapshot["as_of_utc"]))
    rk = validate_record_kind(str(snapshot["record_kind"]))
    mkt = snapshot.get("market_analysis") or {}
    ev_an = snapshot.get("events_analysis") or {}
    ev_reg = snapshot.get("evidence_registry") or {}
    if not isinstance(ev_reg, Mapping):
        raise Invalid("v4_brief_missing_evidence_registry")

    # P1-07: Validate controlled entity slot bindings strictly against verified_security_master!
    validated_slot_items: list[dict[str, str]] = []
    if controlled_watchlist_slot:
        if not isinstance(verified_security_master, Mapping) or not verified_security_master:
            raise Invalid("v4_entity_slot_requires_verified_security_master")
        for item in controlled_watchlist_slot[:3]:
            code = str(item.get("stock_code") or "").strip()
            cname = str(item.get("company_name") or "").strip()
            if not code or not cname:
                raise Invalid("v4_entity_slot_missing_code_or_name")
            master_name = verified_security_master.get(code)
            if not master_name or master_name.strip() != cname:
                raise Invalid(f"v4_entity_slot_security_master_mismatch:{cname}({code})!={master_name}")
            raw_note = str(item.get("note") or "客观量价观察样本")
            if _STOCK_CODE_RE.search(raw_note):
                raise Invalid(f"v4_entity_slot_note_forbids_stock_code:{code}")
            validated_slot_items.append(
                {
                    "stock_code": code,
                    "company_name": master_name.strip(),
                    "note": _sanitize_prose_text(raw_note),
                }
            )

    # P1-05: Filter M3 correction summaries strictly by created_at_utc <= as_of_utc!
    pit_corrections: list[Mapping[str, Any]] = []
    for corr in correction_summaries:
        c_ts = corr.get("created_at_utc")
        if type(c_ts) is str and c_ts.strip():
            if normalize_utc_key(c_ts) <= as_of:
                pit_corrections.append(corr)

    # 1. Build ordered display-permitted citation map ([M1] for market, [E1..Ek] for displayable events)
    mkt_ref = str(mkt.get("market_evidence_ref") or "")
    mkt_meta = ev_reg.get(mkt_ref)
    if not isinstance(mkt_meta, Mapping) or not _display_permitted(mkt_meta, permission_policy=permission_policy):
        raise Invalid("v4_brief_market_evidence_not_display_permitted")

    citation_map: dict[str, str] = {"M1": mkt_ref}
    ref_to_tag: dict[str, str] = {mkt_ref: "M1"}
    ev_counter = 0

    def _register_display_ref(ref: str) -> str | None:
        nonlocal ev_counter
        if ref in ref_to_tag:
            return ref_to_tag[ref]
        meta = ev_reg.get(ref)
        if not isinstance(meta, Mapping) or not _display_permitted(meta, permission_policy=permission_policy):
            return None
        ev_counter += 1
        tag = f"E{ev_counter}"
        citation_map[tag] = ref
        ref_to_tag[ref] = tag
        return tag

    def _format_tags(refs: Sequence[str]) -> str:
        tags: list[str] = []
        for r in refs:
            t = _register_display_ref(str(r))
            if t and t not in tags:
                tags.append(t)
        return "".join(f"[{t}]" for t in tags)

    # P1-04: Reconstruct mixed-source events strictly from display-permitted evidence so denied titles NEVER leak!
    def _reconstruct_displayable_event(ev: Mapping[str, Any]) -> tuple[dict[str, Any], list[str]] | None:
        orig_refs = [str(r) for r in (ev.get("evidence_refs") or [])]
        valid_refs = [
            rs
            for rs in orig_refs
            if isinstance(ev_reg.get(rs), Mapping) and _display_permitted(ev_reg[rs], permission_policy=permission_policy)
        ]
        if not valid_refs:
            return None
        ev_copy = dict(ev)
        if len(valid_refs) < len(orig_refs):
            rebuilt_title = next(
                (str(ev_reg[r].get("title") or "").strip() for r in valid_refs if str(ev_reg[r].get("title") or "").strip()),
                "",
            )
            if not rebuilt_title:
                return None
            ev_copy["title"] = rebuilt_title
            ev_copy["summary"] = rebuilt_title
        return ev_copy, valid_refs

    state_3d = mkt.get("market_state_3d") or {}
    dims_5 = list(state_3d.get("dimensions_5") or [])
    anomalies = list(mkt.get("anomalies") or [])
    sectors = list(mkt.get("sectors") or [])
    scenarios = list(snapshot.get("scenarios") or [])
    settlements = list(snapshot.get("judgment_settlements") or [])
    tracked_changes = list(snapshot.get("tracked_changes") or [])
    deltas = list(snapshot.get("deltas") or [])
    coverage_gaps = list(snapshot.get("coverage_gaps") or [])
    approved_claims = list(review_result.get("approved_claims") or [])
    catalyst_notes_by_id = {
        str(n["event_id"]): n for n in (review_result.get("catalyst_notes") or []) if isinstance(n, Mapping)
    }

    displayable_catalysts = [
        rebuilt
        for ev in (ev_an.get("today_catalysts") or [])[:3]
        for rebuilt in [_reconstruct_displayable_event(ev)]
        if rebuilt is not None
    ]
    displayable_radar = [
        rebuilt
        for ev in (ev_an.get("selected_radar") or [])[:5]
        for rebuilt in [_reconstruct_displayable_event(ev)]
        if rebuilt is not None
    ]
    # P1-04: Drop tracked_changes if ANY of its evidence refs is display-denied (summary embeds denied title!)
    displayable_tracked: list[tuple[Mapping[str, Any], list[str]]] = []
    for tc in tracked_changes[:5]:
        orig_tc_refs = [str(r) for r in (tc.get("evidence_refs") or [])]
        ok_tc_refs = [
            r
            for r in orig_tc_refs
            if isinstance(ev_reg.get(r), Mapping) and _display_permitted(ev_reg[r], permission_policy=permission_policy)
        ]
        if ok_tc_refs and len(ok_tc_refs) == len(orig_tc_refs):
            displayable_tracked.append((tc, ok_tc_refs))

    # Pre-register display refs for approved claims (P1-04: ALL refs must be display-permitted so mixed-source denied titles NEVER leak into Appendix!)
    displayable_claims: list[dict[str, Any]] = []
    for c in approved_claims:
        orig_c_refs = [str(r) for r in (c.get("evidence_refs") or [])]
        c_refs = [
            r
            for r in orig_c_refs
            if isinstance(ev_reg.get(r), Mapping) and _display_permitted(ev_reg[r], permission_policy=permission_policy)
        ]
        if c_refs and len(c_refs) == len(orig_c_refs):
            displayable_claims.append({**dict(c), "display_refs": c_refs})

    # ---------------- Core 3-Sentence Conclusion (shared by Layer 1 & Layer 2 Module 1) ----------------
    struct_zh = str(state_3d.get("structure_zh") or "未知")
    evol_zh = str(state_3d.get("evolution_zh") or "冷启动待对比")
    up_cnt = mkt.get("up_sector_count")
    univ = int(mkt.get("universe_size", 31))
    extreme_flags = list(state_3d.get("extreme_flags") or [])
    extreme_zh = "、".join(_EXTREME_LABELS_ZH.get(f, f) for f in extreme_flags)

    llm_bullets = [
        _sanitize_prose_text(b)
        for b in (review_result.get("summary_bullets") or [])
        if isinstance(b, str) and b.strip()
    ]
    det_sentence_refs: list[list[str]] = [[mkt_ref], [mkt_ref], [mkt_ref]]
    if len(llm_bullets) == 3 and not review_result.get("degraded"):
        three_sentences = llm_bullets
    else:
        s1 = (
            f"市场呈{struct_zh}且处于{evol_zh}阶段，{univ}个一级行业中"
            f"{up_cnt if up_cnt is not None else '未知'}个上涨"
            + (f"，触发{extreme_zh}预警。" if extreme_zh else "。")
        )
        s1_refs = [mkt_ref]
        if anomalies:
            s2 = f"核心异常为{_sanitize_prose_text(anomalies[0]['summary'])}，成交占比仅反映活跃度，尚不足以确认真实资金净流向。"
            s2_refs = [mkt_ref]
        elif displayable_catalysts:
            s2 = f"今日重要催化聚焦{_sanitize_prose_text(displayable_catalysts[0][0]['title'])}，须结合后续经营与量价验证。"
            s2_refs = list(displayable_catalysts[0][1])
        else:
            s2 = "今日未出现高置信度新增催化或显著量价背离，暂缺足够证据解释局部结构分化。"
            s2_refs = [mkt_ref]

        if displayable_radar:
            s3 = f"明日及七日内重点验证{_sanitize_prose_text(displayable_radar[0][0]['title'])}，并跟踪市场广度与强弱行业持续性。"
            s3_refs = list(displayable_radar[0][1])
        elif scenarios:
            inds = scenarios[0].get("priority_indicators") or scenarios[0].get("watch_indicators") or ["行业上涨广度"]
            s3 = f"下一交易日重点观察{_sanitize_prose_text(str(inds[0]))}及基准情景失效条件是否触发。"
            s3_refs = [mkt_ref]
        else:
            s3 = "下一交易日重点跟踪行业上涨广度是否扩散以及前期主线成交集中度是否缓解。"
            s3_refs = [mkt_ref]
        three_sentences = [s1, s2, s3]
        det_sentence_refs = [s1_refs, s2_refs, s3_refs]

    # ---------------- Layer 1: Quick Summary (<=60s, clean, ZERO tags/URLs/IDs/stock codes, deterministic <=300 char cap) ----------------
    def _clip_zh(s: str, limit: int) -> str:
        s_clean = s.strip()
        if len(s_clean) <= limit:
            return s_clean
        return s_clean[: max(1, limit - 1)].rstrip("，、；： ") + "。"

    risk_focus = (
        f"触发{extreme_zh}预警，警惕高拥挤或缩量放大波动。"
        if extreme_zh
        else (
            f"存在{len(anomalies)}项量价背离，防范逻辑证伪。"
            if anomalies
            else "无新增极端风险标记，留意披露覆盖缺口。"
        )
    )
    tomorrow_focus = (
        f"跟踪{displayable_radar[0][0]['time_bucket_zh']}「{_clip_zh(_sanitize_prose_text(displayable_radar[0][0]['title']), 26)}」落地。"
        if displayable_radar
        else "观察行业广度扩散与前期主线持续性。"
    )
    three_clipped = [_clip_zh(s, 62) for s in three_sentences]
    risk_clipped = _clip_zh(risk_focus, 46)
    tomorrow_clipped = _clip_zh(tomorrow_focus, 46)
    quick_lines = [
        f"# 盘后极速摘要｜{td}",
        "",
        f"1. {three_clipped[0]}",
        f"2. {three_clipped[1]}",
        f"3. {three_clipped[2]}",
        "",
        f"**最大风险**：{risk_clipped}",
        f"**明日重点**：{tomorrow_clipped}",
    ]
    quick_summary = "\n".join(quick_lines).strip() + "\n"
    # P2-01 deterministic safety trim if still over cap
    qs_body = "\n".join(line for line in quick_lines[1:]).strip()
    if len(qs_body) > MAX_QUICK_SUMMARY_PROSE_CHARS:
        three_clipped = [_clip_zh(s, 48) for s in three_sentences]
        quick_lines = [
            f"# 盘后极速摘要｜{td}",
            "",
            f"1. {three_clipped[0]}",
            f"2. {three_clipped[1]}",
            f"3. {three_clipped[2]}",
            "",
            f"**最大风险**：{_clip_zh(risk_focus, 36)}",
            f"**明日重点**：{_clip_zh(tomorrow_focus, 36)}",
        ]
        quick_summary = "\n".join(quick_lines).strip() + "\n"

    # ---------------- Layer 2: Standard Brief (7 on-demand modules, ONLY Module 1 always present) ----------------
    brief_sections: list[str] = [f"# 盘后研究情报日报｜{td}", ""]
    rendered_modules: list[str] = ["core_conclusion_market_state"]

    # Module 1 (Always Present): 今日核心结论与市场状态 (P1-02: attach exact supporting refs, never blanket [M1] on ungrounded prose!)
    m1_tag = _format_tags([mkt_ref])
    using_llm_bullets = len(llm_bullets) == 3 and not review_result.get("degraded")
    brief_sections.append("## 今日核心结论与市场状态")
    brief_sections.append("")
    for idx_s, sent in enumerate(three_sentences, 1):
        if using_llm_bullets and idx_s - 1 < len(displayable_claims):
            sent_tag = _format_tags(displayable_claims[idx_s - 1]["display_refs"])
        elif not using_llm_bullets:
            # P1-02: Bind exact supporting refs (e.g. [E1] for catalyst/radar sentences, [M1] for market breadth/anomalies)!
            sent_tag = _format_tags(det_sentence_refs[idx_s - 1])
        else:
            sent_tag = _format_tags(displayable_claims[0]["display_refs"]) if displayable_claims else m1_tag
        brief_sections.append(f"{idx_s}. {sent} {sent_tag}".rstrip())
    brief_sections.append("")
    brief_sections.append(
        f"- **市场三维状态**：结构={struct_zh}｜演变={evol_zh}｜极端标记={extreme_zh or '无'} {m1_tag}"
    )
    if dims_5:
        brief_sections.append("")
        brief_sections.append("| 维度 | 当日状态 | 较昨日变化/口径 |")
        brief_sections.append("|---|---|---|")
        for d in dims_5:
            dir_zh = str(d["direction"]).replace("insufficient_history", "历史不足").replace("invalid_denominator", "分母无效")
            brief_sections.append(f"| {d['dimension']} | {d['state']} | {dir_zh} |")
    brief_sections.append("")

    # Module 2 (On-Demand): 市场主线、资金轮动与异常信号 (max 3 directions + anomalies; ZERO raw gain ranking tables!)
    notable_sectors = [
        s
        for s in sectors
        if s.get("confirmed_state") in ("sustained_strong", "strength_weakening", "relative_improving")
        or s.get("immediate_downgraded")
        or s.get("triggers_forced_dual_review_numeric")
    ]
    notable_sectors.sort(
        key=lambda s: (
            0 if s.get("immediate_downgraded") else (1 if s.get("confirmed_state") == "sustained_strong" else 2),
            -abs(float(s["r5_pct"])) if s.get("r5_pct") is not None else 0.0,
            str(s["sector_code"]),
        )
    )
    top_directions = notable_sectors[:3]
    if top_directions or anomalies:
        rendered_modules.append("themes_rotation_anomalies")
        brief_sections.append("## 市场主线、资金轮动与异常信号")
        brief_sections.append("")
        if top_directions:
            brief_sections.append("以下展示本期具备持续强弱特征或显著异动的重点研究方向（成交占比仅为交易活跃度代理，不代表真实资金净流向）：")
            brief_sections.append("")
            for s in top_directions:
                st_zh = s.get("confirmed_state_zh") or "未确认"
                r1_s = _fmt_metric_or_gap_zh(s.get("r1_pct"))
                r5_s = _fmt_metric_or_gap_zh(s.get("r5_pct"), s.get("r5_status"))
                r20_s = _fmt_metric_or_gap_zh(s.get("r20_pct"), s.get("r20_status"))
                z_s = _fmt_metric_or_gap_zh(s.get("z_score_60d"), s.get("z_status"))
                downg = "；触发立即降级风险提示" if s.get("immediate_downgraded") else ""
                brief_sections.append(
                    f"- **{s['name_zh']}（{st_zh}）**：相对基准1日/5日/20日超额={r1_s}/{r5_s}/{r20_s}，60日标准化异动={z_s}{downg} {m1_tag}"
                )
            brief_sections.append("")
        if anomalies:
            brief_sections.append("**Wave 0 量价与广度异常背离**：")
            for anom in anomalies[:3]:
                brief_sections.append(
                    f"- **{anom['anomaly_name_zh']}（{anom['subject_name_zh']}）**：{_sanitize_prose_text(anom['summary'])} {m1_tag}"
                )
            brief_sections.append("")
        # Optional certified Observe-Only controlled entity slot (ONLY populated from verified_security_master!)
        if validated_slot_items:
            brief_sections.append("<!-- V4_ENTITY_SLOT_START -->")
            brief_sections.append("**受控龙头观察槽位（仅作研究观察参考，不含评级与买卖价位）**：")
            for item in validated_slot_items:
                brief_sections.append(f"- {item['company_name']}（{item['stock_code']}）：{item['note']} {m1_tag}")
            brief_sections.append("<!-- V4_ENTITY_SLOT_END -->")
            brief_sections.append("")

    # Module 3 (On-Demand): 重大催化、产业链传导与公司验证 (max 3 catalysts, 7-field structure, Chinese sector names!)
    sector_code_to_zh: dict[str, str] = {
        str(s["sector_code"]): str(s["name_zh"])
        for s in sectors
        if s.get("sector_code") and s.get("name_zh")
    }
    if not sector_code_to_zh:
        tax = load_v2_taxonomy()
        sector_code_to_zh = {str(spec.sector_code): str(spec.name_zh) for spec in tax.sectors}

    if displayable_catalysts:
        rendered_modules.append("catalysts_chain_company_verify")
        brief_sections.append("## 重大催化、产业链传导与公司验证")
        brief_sections.append("")
        for ev, refs in displayable_catalysts:
            tags = _format_tags(refs)
            title_clean = _sanitize_prose_text(ev["title"])
            note = catalyst_notes_by_id.get(str(ev["event_id"]))
            if ev.get("has_verified_expectation_benchmark"):
                if ev.get("expectation_material_deviation") is False:
                    bm_text = "已命中冻结预期基准，但未见实质偏离（基本符合既有预期）"
                else:
                    bm_text = "已命中冻结预期基准并出现实质偏离"
            else:
                bm_text = "缺乏可验证一致预期基准，标记未知，不作超预期外推"
            mapped_sectors = [
                sector_code_to_zh.get(str(sc), str(sc))
                for sc in (ev.get("impact_sectors") or [])
                if str(sc).strip()
            ]
            sectors_zh = "、".join(dict.fromkeys(mapped_sectors)) or "跨市场/待明确"
            mech = (_sanitize_prose_text(note["impact_mechanism"]) if note else "尚待结合后续订单、价格与产能数据确认传导深度").rstrip("。.;；")
            counter = (_sanitize_prose_text(note["counterargument"]) if note else "若落地节奏不及预期或行业竞争加剧，传导可能受阻").rstrip("。.;；")
            verify = (_sanitize_prose_text(note["verification_node"]) if note else "跟踪后续官方执行细则、经营披露及板块相对强度变化").rstrip("。.;；")
            ev_st_zh = _STATUS_LABELS_ZH.get(str(ev.get("effective_status") or ""), str(ev.get("effective_status") or "待核验"))
            brief_sections.append(f"### {title_clean} {tags}")
            brief_sections.append(f"- **事件事实**：状态={ev_st_zh}，实际/基准日={ev.get('actual_event_date') or ev.get('effective_event_date') or '待定'}。")
            brief_sections.append(f"- **新增信息**：{bm_text}。")
            brief_sections.append(f"- **影响机制**：{mech}。")
            brief_sections.append(f"- **相关行业**：直接映射={sectors_zh}；间接上下游影响待进一步核验。")
            brief_sections.append("- **相关公司**：业务暴露证据充分度=未知（Wave 0 暂未接入双层财报池，不强判为概念关联 D）。")
            brief_sections.append(f"- **反方解释**：{counter}。")
            brief_sections.append(f"- **验证节点与失效条件**：{verify}；若官方取消、延期或经营数据证伪则失效。")
            brief_sections.append("")

    # Module 4 (On-Demand): 宏观变化与风险雷达 (change-triggered, max 2 items)
    risk_items: list[tuple[str, str]] = []
    if extreme_flags:
        risk_items.append(
            (
                f"市场极端风险标记（{extreme_zh}）",
                f"触发依据为当日三维市场极端状态监测，解除条件为上涨广度与成交集中度回归常态区间 {m1_tag}",
            )
        )
    downgraded_secs = [s for s in sectors if s.get("immediate_downgraded")]
    if downgraded_secs and len(risk_items) < 2:
        names = "、".join(str(s["name_zh"]) for s in downgraded_secs[:3])
        risk_items.append(
            (
                f"行业强势立即降级风险（{names}）",
                f"触发单日超额≤-2个百分点、Z≤-2或重大负面证伪，恢复须重新满足连续两日确认 {m1_tag}",
            )
        )
    if risk_items:
        rendered_modules.append("macro_changes_risk_radar")
        brief_sections.append("## 宏观变化与风险雷达")
        brief_sections.append("")
        brief_sections.append("- **国内与海外宏观分述**：本期无新增已确认宏观指标实质偏差，暂不重复播报未变化数据，严禁凭单一海外指标外推国内整体流动性。")
        for r_title, r_desc in risk_items[:2]:
            brief_sections.append(f"- **{r_title}**：{r_desc}")
        brief_sections.append("")

    # Module 5 (On-Demand): 明日情景推演与七日事件雷达
    if scenarios or displayable_radar:
        rendered_modules.append("tomorrow_scenarios_7d_radar")
        brief_sections.append("## 明日情景推演与七日事件雷达")
        brief_sections.append("")
        if scenarios:
            brief_sections.append("| 情景 | 触发条件 | 预期传导 | 失效条件 |")
            brief_sections.append("|---|---|---|---|")
            for sc in scenarios[:3]:
                brief_sections.append(
                    f"| {sc['scenario_name_zh']} | {_sanitize_prose_text(sc['trigger_condition'])} | "
                    f"{_sanitize_prose_text(sc['expected_transmission'])} | {_sanitize_prose_text(sc['invalidation_condition'])} |"
                )
            brief_sections.append("")
        if displayable_radar:
            brief_sections.append("**未来七日事件雷达（硬时间分桶，不跨桶补偿）**：")
            for ev, refs in displayable_radar:
                tags = _format_tags(refs)
                d_label = ev.get("effective_event_date") or "日期待定"
                brief_sections.append(
                    f"- **[{ev['time_bucket_zh']}] {d_label}**｜{_sanitize_prose_text(ev['title'])}（6D桶内分={ev['bucket_score']}）{tags}"
                )
            brief_sections.append("")

    # Module 6 (On-Demand): 历史判断验证与纠偏 (max 3 items; personal_display-permitted & PIT-bounded only!)
    denied_display_titles = [
        str(m.get("title") or "").strip()[:48]
        for m in ev_reg.values()
        if isinstance(m, Mapping)
        and not _display_permitted(m, permission_policy=permission_policy)
        and len(str(m.get("title") or "").strip()) >= 2
    ]
    displayable_settlements: list[tuple[Mapping[str, Any], list[str]]] = []
    for js in settlements:
        orig_js_refs = [str(r) for r in (js.get("evidence_refs") or [])]
        ok_js_refs = [
            r
            for r in orig_js_refs
            if isinstance(ev_reg.get(r), Mapping) and _display_permitted(ev_reg[r], permission_policy=permission_policy)
        ]
        if orig_js_refs and len(ok_js_refs) < len(orig_js_refs):
            continue
        js_text = f"{js.get('statement') or ''} {js.get('error_reason') or ''}"
        if any(snip in js_text for snip in denied_display_titles):
            continue
        displayable_settlements.append((js, ok_js_refs))

    if displayable_settlements or pit_corrections:
        rendered_modules.append("historical_judgment_verification")
        brief_sections.append("## 历史判断验证与纠偏")
        brief_sections.append("")
        status_zh = {
            "realized": "已兑现",
            "invalidated": "已失效",
            "expired_insufficient_evidence": "到期证据不足",
            "pending": "待验证",
        }
        for js, ok_js_refs in displayable_settlements[:3]:
            st_lbl = status_zh.get(str(js.get("new_status")), str(js.get("new_status")))
            tags = _format_tags(ok_js_refs)
            reason = f"（原因：{_sanitize_prose_text(str(js['error_reason']))}）" if js.get("error_reason") else ""
            brief_sections.append(
                f"- **{st_lbl}**｜{_sanitize_prose_text(str(js['statement']))}{reason} {tags}".rstrip()
            )
        for corr in pit_corrections[:2]:
            brief_sections.append(
                f"- **M3 更正记录**｜{_sanitize_prose_text(str(corr.get('corrected_summary') or ''))}（原因：{_sanitize_prose_text(str(corr.get('error_reason') or ''))}）"
            )
        brief_sections.append("")

    # Module 7 (On-Demand): 我的关注与重要变化 (max 5 items)
    if displayable_tracked:
        rendered_modules.append("my_watchlist_changes")
        brief_sections.append("## 我的关注与重要变化")
        brief_sections.append("")
        for tc, refs in displayable_tracked:
            tags = _format_tags(refs)
            dt_zh = _DELTA_LABELS_ZH.get(str(tc.get("delta_type")), str(tc.get("delta_type")))
            brief_sections.append(
                f"- **[{dt_zh}] {_sanitize_prose_text(str(tc['title']))}**：{_sanitize_prose_text(str(tc['summary']))} {tags}"
            )
        brief_sections.append("")

    standard_brief = "\n".join(brief_sections).strip() + "\n"

    # ---------------- Layer 3: Verification Appendix (same snapshot, display-permitted provenance & audit) ----------------
    app_lines: list[str] = [
        f"# 核验附录｜{td}",
        "",
        "## 1. 同源快照与契约锚点",
        f"- **snapshot_id**：`{snap_id}`",
        f"- **snapshot_digest**：`{snap_digest}`",
        f"- **trade_date / as_of_utc**：`{td}` / `{as_of}`",
        f"- **record_kind / replay_tag**：`{rk}` / `{snapshot.get('replay_tag')}`",
        f"- **v4_contract_fingerprint**：`{snapshot.get('v4_contract_fingerprint')}`",
        f"- **呈现模块（按需触发）**：`{', '.join(rendered_modules)}`",
        "",
        "## 2. 合法可核验证据清单（仅 personal_display=True）",
    ]
    for tag, ev_ref in citation_map.items():
        meta = ev_reg[ev_ref]
        kind_s = str(meta.get("evidence_kind") or "unknown")
        pub_s = str(meta.get("published_at_utc") or "unknown")
        rec_s = str(meta.get("received_at_utc") or "unknown")
        srcs = ", ".join(meta.get("source_ids") or ([meta["source_id"]] if meta.get("source_id") else [])) or "verified_internal_bundle"
        lics = ", ".join(meta.get("source_licenses") or [])
        title_s = _sanitize_prose_text(str(meta.get("title") or meta.get("trade_date") or ""))
        app_lines.append(
            f"- **[{tag}]** `{ev_ref}`｜类型={kind_s}｜来源={srcs}｜许可={lics}｜公开={pub_s}｜接收={rec_s}｜摘要={title_s}"
        )

    app_lines.extend(
        [
            "",
            "## 3. 覆盖缺口与计算口径说明",
            f"- **覆盖缺口**：{'; '.join(coverage_gaps) if coverage_gaps else '无'}",
            f"- **结构化 Delta 总数**：{len(deltas)}；**全分母评估事件候选数**：{ev_an.get('total_evaluated_candidates', 0)}",
            "",
            "## 4. 动态模型审校与反方裁决审计",
            f"- **审校模式**：`{review_result.get('review_mode')}`｜**实际 POST 次数**：`{review_result.get('llm_posts_used', 0)}`｜**是否降级**：`{review_result.get('degraded')}`",
            f"- **触发原因**：`{', '.join(review_result.get('triggers') or []) or 'none'}`",
        ]
    )
    if review_result.get("degraded_reason"):
        app_lines.append(f"- **降级原因**：`{review_result['degraded_reason']}`")

    app_lines.append("")
    app_lines.append("### 审校通过命题与反方意见")
    for c in displayable_claims:
        g_zh = _GRADE_LABELS_ZH.get(str(c.get("grade")), str(c.get("grade")))
        ca = f"｜反方：{c['review_counterargument']}" if c.get("review_counterargument") else ""
        ver = f"｜裁决={c['review_verdict']}" if c.get("review_verdict") else ""
        app_lines.append(
            f"- `{c['claim_id']}` [{c['kind']}/{c['time_window']}/{g_zh}]{ver}：{_sanitize_prose_text(str(c['statement']))}｜失效条件：{_sanitize_prose_text(str(c['invalidation']))}{ca}"
        )
    dropped = list(review_result.get("dropped_claims") or [])
    if dropped:
        app_lines.append("")
        app_lines.append("### 反方删除（DROP）命题审计")
        for dc in dropped:
            dc_refs = [str(r) for r in (dc.get("evidence_refs") or [])]
            dc_all_displayable = bool(dc_refs) and all(
                isinstance(ev_reg.get(r), Mapping) and _display_permitted(ev_reg[r], permission_policy=permission_policy)
                for r in dc_refs
            )
            if dc_all_displayable:
                app_lines.append(
                    f"- `{dc['claim_id']}` [DROP]：{_sanitize_prose_text(str(dc['statement']))}｜原因：{_sanitize_prose_text(str(dc.get('review_reason') or ''))}"
                )
            else:
                # P1-04: Never expose raw statement of a DROPped claim backed by display-denied evidence!
                app_lines.append(f"- `{dc['claim_id']}` [DROP]：含非公开展示受限证据，原始表述已脱敏拦截")

    verification_appendix = "\n".join(app_lines).strip() + "\n"

    return {
        "snapshot_id": snap_id,
        "snapshot_digest": snap_digest,
        "trade_date": td,
        "as_of_utc": as_of,
        "record_kind": rk,
        "rendered_modules": rendered_modules,
        "quick_summary": quick_summary,
        "standard_brief": standard_brief,
        "verification_appendix": verification_appendix,
        "citation_map": citation_map,
        "displayed_evidence_refs": list(citation_map.values()),
        "quick_summary_chars": len(quick_summary.strip()),
        "standard_brief_chars": len(standard_brief.strip()),
    }


def render_and_publish_v4_brief(
    *,
    snapshot: Mapping[str, Any],
    review_result: Mapping[str, Any],
    run_id: str,
    v4_data_dir: str | Path | None = None,
    v3_data_dir: str | Path | None = None,
    publish: bool = True,
    active_secrets: Sequence[str] = (),
    controlled_watchlist_slot: Sequence[Mapping[str, Any]] = (),
    verified_security_master: Mapping[str, str] | None = None,
    correction_summaries: Sequence[Mapping[str, Any]] = (),
    permission_policy: Mapping[str, Mapping[str, bool]] | None = None,
) -> dict[str, Any]:
    """Render 3 layers from one snapshot, pass all 5 v4_brief_guard defenses, and atomically publish immutable files."""
    verify_review_result_digest(review_result)
    rendered = render_v4_three_layers(
        snapshot=snapshot,
        review_result=review_result,
        permission_policy=permission_policy,
        controlled_watchlist_slot=controlled_watchlist_slot,
        verified_security_master=verified_security_master,
        correction_summaries=correction_summaries,
    )
    allowed_codes = [str(item["stock_code"]).strip() for item in controlled_watchlist_slot if item.get("stock_code")]
    guard_report = guard_v4_brief_bundle(
        snapshot=snapshot,
        review_result=review_result,
        quick_summary=rendered["quick_summary"],
        standard_brief=rendered["standard_brief"],
        verification_appendix=rendered["verification_appendix"],
        citation_map=rendered["citation_map"],
        displayed_evidence_refs=rendered["displayed_evidence_refs"],
        active_secrets=active_secrets,
        allowed_slot_stock_codes=allowed_codes,
        verified_security_master=verified_security_master,
        permission_policy=permission_policy,
    )

    eval_payload = {
        "schema_version": 1,
        "layer_id": "intelligence_core",
        "run_id": run_id,
        "trade_date": rendered["trade_date"],
        "as_of_utc": rendered["as_of_utc"],
        "record_kind": rendered["record_kind"],
        "snapshot_id": rendered["snapshot_id"],
        "snapshot_digest": rendered["snapshot_digest"],
        "review_digest": review_result.get("review_digest"),
        "review_mode": review_result.get("review_mode"),
        "llm_posts_used": int(review_result.get("llm_posts_used", 0)),
        "degraded": bool(review_result.get("degraded")),
        "rendered_modules": rendered["rendered_modules"],
        "quick_summary_chars": rendered["quick_summary_chars"],
        "standard_brief_chars": rendered["standard_brief_chars"],
        "citation_count": len(rendered["citation_map"]),
        "guard_passed": True,
        "claim_count": len(review_result.get("approved_claims") or []),
        "dropped_claim_count": len(review_result.get("dropped_claims") or []),
        "total_evaluated_candidates": (snapshot.get("events_analysis") or {}).get("total_evaluated_candidates", 0),
        "selected_radar_count": len((snapshot.get("events_analysis") or {}).get("selected_radar") or []),
        "coverage_gaps": list(snapshot.get("coverage_gaps") or []),
    }
    eval_payload["eval_digest"] = digest(eval_payload)

    if not publish:
        return {
            "status": "RENDERED_DRY_RUN",
            "published": False,
            "run_dir": None,
            "guard_report": guard_report,
            "eval_record": eval_payload,
            **rendered,
        }

    paths = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
    run_dir = _safe_run_dir(paths.runs_dir, rendered["record_kind"], run_id)
    run_dir.mkdir(parents=True, exist_ok=True)

    artifact_bytes: dict[str, bytes] = {
        "quick_summary.md": rendered["quick_summary"].encode("utf-8"),
        "standard_brief.md": rendered["standard_brief"].encode("utf-8"),
        "verification_appendix.md": rendered["verification_appendix"].encode("utf-8"),
        "snapshot.json": (json.dumps(dict(snapshot), ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        "review_audit.json": (
            json.dumps({"review_result": dict(review_result), "guard_report": guard_report}, ensure_ascii=False, indent=2, sort_keys=True)
            + "\n"
        ).encode("utf-8"),
        "eval.json": (json.dumps(eval_payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8"),
    }

    with advisory_file_lock(paths.lock_path):
        # P1-09: Verify existing committed manifest BEFORE writing or repairing ANY file in run_dir!
        intended_hashes = {fname: hashlib.sha256(raw_b).hexdigest() for fname, raw_b in artifact_bytes.items()}
        manifest_path = run_dir / "publish_manifest.json"
        if manifest_path.exists():
            old_m = json.loads(manifest_path.read_text(encoding="utf-8"))
            if old_m.get("artifacts_sha256") != intended_hashes:
                raise Invalid("v4_publish_manifest_immutable_conflict")

        file_hashes: dict[str, str] = {}
        all_existed = True
        for fname, raw_b in artifact_bytes.items():
            f_sha, existed = _exclusive_publish_immutable(run_dir / fname, raw_b)
            file_hashes[fname] = f_sha
            if not existed:
                all_existed = False

        manifest_obj = {
            "schema_version": 1,
            "status": "COMMITTED",
            "run_id": run_id,
            "record_kind": rendered["record_kind"],
            "trade_date": rendered["trade_date"],
            "as_of_utc": rendered["as_of_utc"],
            "snapshot_id": rendered["snapshot_id"],
            "snapshot_digest": rendered["snapshot_digest"],
            "artifacts_sha256": file_hashes,
        }
        if manifest_path.exists():
            manifest_sha = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
            pub_status = "ALREADY_COMMITTED_IDENTICAL"
        else:
            manifest_sha = _atomic_write_json(manifest_path, manifest_obj)
            pub_status = "RECOVERED_COMMITTED" if all_existed else "COMMITTED"

    return {
        "status": pub_status,
        "published": True,
        "run_dir": str(run_dir),
        "manifest_sha256": manifest_sha,
        "artifacts_sha256": file_hashes,
        "guard_report": guard_report,
        "eval_record": eval_payload,
        **rendered,
    }


def publish_v4_correction_addendum(
    *,
    correction_record: Mapping[str, Any],
    v4_data_dir: str | Path | None = None,
    v3_data_dir: str | Path | None = None,
    active_secrets: Sequence[str] = (),
) -> dict[str, Any]:
    """Publish a separate immutable M3 correction addendum without modifying original briefs or writing reminder ACKs."""
    rk = validate_record_kind(str(correction_record["record_kind"]))
    corr_id = str(correction_record["correction_id"])
    created_at = normalize_utc_key(str(correction_record["created_at_utc"]))
    summary = str(correction_record["corrected_summary"] or "").strip()
    reason = str(correction_record["error_reason"] or "").strip()

    addendum_md = (
        "\n".join(
            [
                f"# M3 事实更正附页｜{corr_id}",
                "",
                f"- **原根对象**：`{correction_record['root_id']}`（前驱：`{correction_record['supersedes_id']}`）",
                f"- **登记时间（UTC）**：`{created_at}`",
                f"- **错误原因**：{reason}",
                f"- **影响对象**：{', '.join(str(x) for x in correction_record['affected_objects'])}",
                f"- **更正说明**：{summary}",
                "- **不变性声明**：原始日报、原始快照及原始评价保持绝对不可变；本更正附页独立发布且不产生原提醒 ACK。",
            ]
        )
        + "\n"
    )
    # Wave 0.1 P0-2: Guard M3 addendum via standard_brief channel (all secret/path/attribution/L1-L5/stock-code/SW_*
    # defenses enforced WITHOUT falsely applying quick_summary's 320-char prose limit to full 64-hex-ID addenda!).
    from .v4_brief_guard import _URL_RE, check_no_sensitive_leak_or_entity_misblock

    errs = check_no_sensitive_leak_or_entity_misblock(
        quick_summary="",
        standard_brief=addendum_md,
        verification_appendix="",
        active_secrets=active_secrets,
    )
    if _URL_RE.search(addendum_md):
        errs.append("defense5_url_forbidden_in_correction_addendum")
    if errs:
        raise Invalid(f"v4_correction_addendum_guard_failed:{errs[0]}")

    paths = v4_paths(v4_data_dir, v3_data_dir=v3_data_dir)
    corr_dir = _safe_run_dir(paths.runs_dir, rk, f"corr_{corr_id}")
    corr_dir.mkdir(parents=True, exist_ok=True)
    with advisory_file_lock(paths.lock_path):
        md_sha, _ = _exclusive_publish_immutable(corr_dir / "correction_addendum.md", addendum_md.encode("utf-8"))
        manifest = {
            "schema_version": 1,
            "status": "COMMITTED",
            "correction_id": corr_id,
            "root_id": str(correction_record["root_id"]),
            "supersedes_id": str(correction_record["supersedes_id"]),
            "record_kind": rk,
            "skip_reminder_ack": True,
            "original_eval_preserved": True,
            "addendum_sha256": md_sha,
        }
        m_sha = _atomic_write_json(corr_dir / "correction_manifest.json", manifest)

    return {
        "status": "COMMITTED",
        "correction_id": corr_id,
        "correction_dir": str(corr_dir),
        "addendum_sha256": md_sha,
        "manifest_sha256": m_sha,
        "skip_reminder_ack": True,
        "original_eval_preserved": True,
    }
