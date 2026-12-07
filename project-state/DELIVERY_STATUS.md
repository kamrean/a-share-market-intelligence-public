# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-07
- **Current mainline base**: PR #27 merged on `origin/main` (`e8cde0e9b0cceefb59a3891cbb08adf4dcbaeb9e`).
- **Active PR**: PR #28 (`stage8-pr28-deepseek-m2`) — official DeepSeek (`deepseek-chat`) adapter support in `gemini_brief.py`, first real-data + real-DeepSeek local Chinese daily brief (`M2 = USER_ACCEPTED`), removal of VPS deployment and Telegram delivery from `BLUEPRINT.md` and `AGENTS.md`, and narrowed MVP target.
- **Current Stage Goal**: Close out the few remaining MVP output/template polish items, then transition to the post-MVP blueprint upgrade (redesigning overall review/audit logic, market depth, and report output architecture).
- **Work-Package Scope Lock**: Once approved, lock scope to the named files and acceptance criteria; record non-blocking findings in the P2 backlog instead of expanding active scope.

## Unified Status Legend

- `NOT_STARTED`: Not yet implemented.
- `IN_PROGRESS`: Work has begun and milestone acceptance is pending.
- `OFFLINE_VERIFIED`: Offline unit/negative tests pass on authored fixtures.
- `LIVE_FETCHED`: Real external data fetched/parsed successfully; accuracy or research value not yet verified.
- `LIVE_VERIFIED`: Real data or runtime behavior verified against explicit acceptance criteria.
- `USER_ACCEPTED`: Real end-to-end deliverable reviewed and accepted by the user.
- `DEFERRED`: Explicitly deferred by user decision to a later upgrade stage.
- `REMOVED`: Permanently removed from project scope and blueprint by user decision.
- `BLOCKED`: Explicit unresolved blocker prevents progression.

## 1. Real Business Milestone Track

| Milestone | Status | Real Evidence & Honest Assessment |
| --- | --- | --- |
| **M1: Real A-share core data** | `LIVE_VERIFIED` (three `2026-12-04` index closes) / `LIVE_FETCHED` (4 primary news sources and 2 BLS macro series) | The operator verified the three `2026-12-04` closes against exchange publications. PR #27's repeatable seven-request dated capture and optional 369 turnover (`amount`) parsing are `OFFLINE_VERIFIED`, with **0 new live data requests** executed since `2026-12-05`. Daily turnover, sector/constituent contribution, and fund flow (`null`) remain open gaps. |
| **M2: Core MVP — Real-data + real-model local daily brief** | `USER_ACCEPTED` | Executed 1 authorized live DeepSeek (`deepseek-chat`, `official_https`) run over the real `2026-12-05` capture (`3197` input / `1903` output / `5100` total tokens, 8 claims `A1`–`A8`, Red Line 2 clean, zero key leakage). The user reviewed the rendered local three-part Chinese brief on `2026-12-07` and accepted M2 (`USER_ACCEPTED`), while noting minor output-template cleanups for the MVP closeout pass. |
| **M3: Linked corrections (`supersedes`)** | `OFFLINE_VERIFIED` / `DEFERRED` | `PrivateCorrectionLedger` and `gemini_brief correct` are offline-tested (`tests/product/test_gemini_brief.py`). On `2026-12-07`, the user explicitly deferred live M3 drills (`controlled_drill = 0`, `real_market_correction = 0`) to the post-MVP blueprint upgrade. |
| **Former M4/M5/M6: Telegram delivery, VPS deployment & 10-day phone window** | `REMOVED` | Permanently removed from `BLUEPRINT.md` and `AGENTS.md` on `2026-12-07` by user decision. The project delivers clean local model-backed research briefs without Telegram or unattended VPS hosting. |
| **Post-MVP Blueprint Upgrade** | `NOT_STARTED` | Planned immediately after minor MVP closeout polish: overhaul overall review/audit logic, market depth, correction workflows, and report output design. |

### M1 capture and verification

- P4FIRSTDATA completed `operation_id = p4firstdata-daily-20261205-v1` using **9/9 requests**. The `2026-12-05` capture paired the `2026-12-04` market close with same-`as_of` news. The sanitized receipt is `docs/evidence/p4firstdata-observation.json` (SHA-256 `9abd9dccd640ec384d48cc8013eddf43f2498fcdab1a478c980389fda6b99e5c`).
- **369 three-index archive.** The frozen capture requested `fields=date,close` and obtained **6/6 cells** across `2026-12-03` and `2026-12-04` with `market_status = PASS`. The operator compared the three `2026-12-04` closes with official exchange published closes and confirmed exact agreement (`LIVE_VERIFIED`). The `2026-12-03` closes remain `LIVE_FETCHED`.
- **Same-`as_of` primary news.** With `news_status = PASS`, **4/4 primary news sources** were `LIVE_FETCHED`: 30 items for `cninfo_disclosure`, 15 for `fed_press`, 10 for `hkex_news`, and 20 for recovered `nvidia_ir` (0 out-of-scope items).
- **BLS macro sidecar.** The keyless BLS v1 JSON API recovered `bls_macro` (**2/2** `macro_data_verified`): `CUUR0000SA0` (US CPI-U, unadjusted, 1982–84=100) and `CES0000000001` (US Total Nonfarm Payrolls, seasonally adjusted, thousands). Both count solely as macro data.
- **SEC EDGAR.** Returned `HTTP 403` on the final retry (`permanently_abandoned`); does not block MVP.
- **PR #27 dated capture.** `market_intelligence/trading_day_brief.py` supports repeatable seven-request dated captures (reusing still-valid monthly BLS evidence and skipping `sec_edgar`) and optional 369 `amount` parsing (`data369_daily.py`). Real-day capture and live unit verification of `amount` remain optional pending user authorization.

### M2 live DeepSeek run and user acceptance (`2026-12-07`)

- **Adapter & offline coverage.** PR #28 added `--provider deepseek` (`deepseek-chat`, `https://api.deepseek.com/chat/completions`, `json_object`, stdlib pinned-TLS HTTPS, strict Red Line 2 outbound allowlist excluding 369 closes/returns/turnovers, SQLite budget ledger tracking `prompt_tokens`/`completion_tokens`/`total_tokens`, `http_status_402` unbilled-failure classification) alongside existing `--provider gemini` support (`77/77` offline tests in `tests/product/test_gemini_brief.py`).
- **Real host execution.**
  - Preview (`0` requests): `PREVIEW_READY` (`provider=deepseek`, `model=deepseek-chat`, 40 bounded news items + 2 macro series, Red Line 2 clean).
  - First attempt: `http_status_401` (pre-update host key; cleanly logged as unbilled `failed`, zero retries).
  - Second attempt (`p4firstdata-deepseek-20261205-v1-try2:deepseek-chat`, after host key update): `BRIEF_READY` (`official_https`, `1` model request, `3197` input / `1903` output / `5100` total tokens, `8` claims `A1`–`A8`).
  - Sanitized local artifact digests (files remain strictly in private local storage outside Git, verified zero key leakage):
    - Markdown brief SHA-256: `5d99ccd54c507310af819beae6585693883aa450e5f280da9c19f529edde6f75`
    - Structured JSON SHA-256: `5987f43bce4ef7869492978c3874b5565a3331d48dbcdce12e79ca6ef654c228`
- **User acceptance verdict (`2026-12-07`).** User reviewed all three sections and accepted the brief for M2 (`overall_human_verdict = USER_ACCEPTED`, recorded in the private `.eval.json` outside Git).
- **Recorded MVP closeout polish feedback from user review:**
  1. Remove inline `[news:...]` (and raw `[macro:...]`) ID suffixes from human-facing rendered Markdown briefs (keep machine-verifiable IDs strictly in structured JSON/eval artifacts).
  2. Remove the boilerplate manual exchange-comparison note line (`说明：12 月 4 日三项收盘点位已人工核对与交易所公布值一致...`) from future rendered briefs (the operator inspects and repairs any discrepancy directly).
  3. Minor observed model-output details to address during polish or post-MVP upgrade: tighten financial Chinese translation guidance (e.g., `discount rate` -> `贴现率` rather than `折现率`) and align claim citation lists when summarizing >6 news items.

## 2. Immediate MVP Closeout Items (Before Post-MVP Blueprint Upgrade)

1. **Clean rendered Markdown template (user-requested).** Strip raw `[news:...]` / `[macro:...]` inline ID tags from human-facing Markdown while retaining full ID provenance inside private `.json` / `.eval.json`; remove the manual-verification boilerplate line in Part 2.
2. **Optional final polish fixes.** Address small known polish items (PR #26 P2 outbound regex edge-case tests; prompt translation precision such as `discount rate` -> `贴现率`; optional single new-trading-day real capture if the user wants 1 fresh-day verification with 369 `amount` before freezing MVP).
3. **Post-MVP blueprint upgrade planning.** Redesign overall review/audit logic, market depth (turnover, sector/constituent contribution, fund flow), M3 correction workflow, and report output structure.

## 3. Explicitly Deferred to Post-MVP Blueprint Upgrade

- M3 live linked-correction (`supersedes`) drills and upgraded error-handling lifecycle
- Overall audit/review logic redesign and multi-stage report output overhaul
- Multi-model routing / cross-model debate
- Additional data sources (sector/constituent contribution, fund flow)
- Heavy evaluation platforms (retain lightweight local `.eval.json` samples until the upgrade)
- Web UI / dashboard panels

## 4. P2 Backlog (Non-Blocking)

- **Regex regression coverage (from PR #26 review `01a247c0`).**
  - Check that the outbound scan detects a restricted decimal after a dotted prefix.
  - Check that masking an evidence ID embedded in free text leaves the full restricted decimal visible to the scan.
- **Model prompt terminology precision.** Clarify standard Chinese financial terminology (e.g., `discount rate` = `贴现率`) and prevent prose claims from mentioning items beyond the 6-ID citation cap.
- **Lightweight frozen-sample regression evaluation** once the post-MVP audit/output redesign is defined.

## 5. Historical Decisions, Removed Scope & Abandoned Routes (Do Not Reopen)

- **Telegram delivery & VPS deployment (`REMOVED`, `2026-12-07`)**: Permanently removed from `BLUEPRINT.md`, `AGENTS.md`, and project targets by user decision. Do not propose Telegram bots, phone push channels, or unattended VPS release tracks unless explicitly re-requested by the user.
- **BaoStock / Tencent anonymous index probes (`P4B`, `P4D`, `P4T`)**: Closed with preserved receipts; do not reopen or reset quotas.
- **SEC EDGAR (`permanently_abandoned`)**: Returned `HTTP 403` after five P4LIVENEWS attempts plus one final P4FIRSTDATA retry. Do not reopen it.
- **P4FIRSTDATA closeout**: The one-use nine-request operation `p4firstdata-daily-20261205-v1` is complete and its allowance is closed (`docs/evidence/p4firstdata-observation.json`).
- **Windows AppContainer local 1.5B model isolation (`P4BLS`)**: Closed after 2 failed ACL reopen attempts (0 BLS requests, 0 model calls); networkless Linux VM remained design-only.
- **Per-package frozen-HEAD CI governance scripts**: Retired for new PRs in favor of historical regression against merged `7413f1b` plus the full offline product/governance test suites and `git diff --check`.
