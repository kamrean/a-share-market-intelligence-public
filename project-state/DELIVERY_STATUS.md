# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-07
- **Current mainline base**: PR #28 merged on `origin/main` (`4e53c8ef...`).
- **Active PR**: PR #29 (`stage8-pr29-mvp-closeout`) — **MVP formal closeout (`research_mvp_complete` / `USER_ACCEPTED`)**: clean rendered Markdown template without inline IDs or manual-verification boilerplate, strict byte-for-byte backward compatibility for PR #26–#28 legacy roots in `_root_record`, outbound scan regex hardening (PR #26 P2 resolution), and a verified `2026-12-07` post-close 7-request + DeepSeek live run accepted by the user.
- **Current Stage Goal**: **MVP formally closed out (`research_mvp_complete` / `USER_ACCEPTED`)**. Transition immediately to the post-MVP blueprint upgrade covering overall review/audit logic, market depth, and report output redesign.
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
| **M1: Real A-share core data** | `LIVE_VERIFIED` (three `2026-12-04` index closes) / `LIVE_FETCHED` (`2026-12-07` 7/7 live capture, primary news, BLS macro) | Operator verified the three `2026-12-04` closes against exchange publications. On `2026-12-07` post-close, `trading_day_brief.py` executed a real 7/7 `official_https` capture (`daily-brief-2026-12-07-v1`, `market_status = PASS` 6/6 cells, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2, turnover `amount` disabled). Daily turnover, sector/constituent contribution, and fund flow (`null`) remain open post-MVP gaps. |
| **M2 / Core MVP (`research_mvp_complete`): Real-data + real-model local daily brief** | `USER_ACCEPTED` (**MVP Closed Out**) | Verified twice end-to-end in `official_https` mode with DeepSeek (`deepseek-chat`): (1) frozen `2026-12-05` run (`3197`/`1903`/`5100` tokens, 8 claims, legacy Markdown SHA-256 `5d99ccd54c507310af819beae6585693883aa450e5f280da9c19f529edde6f75`, `USER_ACCEPTED`); (2) `2026-12-07` post-close capture + clean-template DeepSeek run (`3185`/`1433`/`4618` tokens, 8 claims, clean Markdown SHA-256 `c973fb201aac0d878ea0fa422a99bef09ead51cf31a7a20811ca39d347d1b5eb`, structured JSON SHA-256 `60b82a0fa6bd91baf60251f39b73f7a995af7a058ee111822b3d224f144c69d2`, `USER_ACCEPTED` on `2026-12-07`). |
| **M3: Linked corrections (`supersedes`)** | `OFFLINE_VERIFIED` / `DEFERRED` | `PrivateCorrectionLedger` and `gemini_brief correct` are offline-tested (`tests/product/test_gemini_brief.py`), and `register_brief` is verified against both clean (`2026-12-07`) and legacy (`2026-12-05`) real briefs in temporary stores. Live M3 drills remain `0` (`controlled_drill = 0`, `real_market_correction = 0`), deferred to the post-MVP blueprint upgrade. |
| **Former M4/M5/M6: Telegram delivery, VPS deployment & 10-day phone window** | `REMOVED` | Permanently removed from `BLUEPRINT.md` and `AGENTS.md` on `2026-12-07` by user decision. |
| **Post-MVP Blueprint Upgrade** | `NOT_STARTED` | Next phase starting immediately after PR #29 merge: overhaul review/audit logic and report output design based on real observed sample gaps before prioritizing additional market-depth data. |

### M1 live captures (`2026-12-05` & `2026-12-07`)

- **Frozen `2026-12-05` capture (`p4firstdata-daily-20261205-v1`).** Completed 9/9 requests (`docs/evidence/p4firstdata-observation.json`, SHA-256 `9abd9dccd640ec384d48cc8013eddf43f2498fcdab1a478c980389fda6b99e5c`). Three `2026-12-04` index closes are `LIVE_VERIFIED`; 4/4 primary news sources (`cninfo_disclosure` 30, `fed_press` 15, `hkex_news` 10, `nvidia_ir` 20) and 2/2 BLS series (`CUUR0000SA0`, `CES0000000001`) succeeded; `sec_edgar` failed with `HTTP 403` (`permanently_abandoned`).
- **`2026-12-07` post-close dated capture (`daily-brief-2026-12-07-v1`).** Executed via `trading_day_brief.py` using **7/7 requests** (`as_of = 2026-12-07T08:43:53.651610Z`, `local_brief_sha256 = 46b9aa87cd44b7e3fea6783ec03e2d48429dcb8200d85b9ace503aa63ce5ac56`): `market_status = PASS` (`6/6` index cells across the two sessions, `official_comparison = NOT_COMPARED`), `news_status = PASS` (**74 fresh items**: `cninfo_disclosure` 30, `fed_press` 14, `hkex_news` 10, `nvidia_ir` 20), and `bls_macro_reused = true` (`2/2` series reused locally with 0 extra requests).
- **Cross-day observation for post-MVP audit design.** Comparing the `2026-12-04` closes fetched in `daily-brief-2026-12-07-v1` against the `2026-12-05` archive revealed minor `0.001`–`0.002` trailing decimal rounding differences from the archive provider. Cross-day bar consistency checks should be handled explicitly in the post-MVP review logic upgrade.

### MVP closeout verification & fixes (`PR #29`, `2026-12-07`)

- **PR #29 cleanups (implemented & verified in `gemini_brief.py` and `tests/product/test_gemini_brief.py`):**
  1. Removed inline `[news:...]`, `[macro:...]`, `[index:...]`, and `[operator:...]` tags from rendered human-facing Markdown while retaining all `evidence_id` / `evidence_ids` fields intact inside private `.json` and `.eval.json`.
  2. Removed the manual exchange-comparison / archive-check boilerplate note line from Part 2 of human-facing Markdown, leaving only the concise missing-field disclosure.
  3. Preserved strict byte-for-byte `_root_record` / `register_brief` verification for legacy PR #26–#28 briefs via `legacy_format=True` while rejecting any 1-byte mutation or mixed format; verified in a temporary store against both the real `2026-12-05` legacy brief (`5d99ccd5...`) and the real `2026-12-07` clean brief (`c973fb20...`).
  4. Hardened `_assert_no_restricted_values` in `gemini_brief.py` to fix two PR #26 outbound scan edge cases: restricted decimals immediately after a dotted prefix (e.g., `v1.<price>`, `prefix.<sci>`) and restricted decimals left exposed next to embedded evidence IDs in free text.
  5. Skipped prompt edits for `discount rate` phrasing ("折现率" vs "贴现率") per explicit user decision (classified as model translation preference, not a pipeline bug).
- **Second live DeepSeek run & MVP closeout verdict (`2026-12-07`).** Executed 0-request preview (`PREVIEW_READY`, 40 news + 2 macro, `10950` prompt bytes) and 1 `official_https` call (`BRIEF_READY`, `deepseek-chat`, `3185` input / `1433` output / `4618` total tokens, 8 claims, zero key leakage, zero Red Line 2 violations). User reviewed the clean `2026-12-07` daily brief, confirmed acceptance (`USER_ACCEPTED` recorded in the private `.eval.json`), and closed out the MVP.

## 2. Immediate Next Stage: Post-MVP Blueprint Upgrade Direction

User-confirmed guiding direction (`2026-12-07`):
- First analyze real observed samples (`2026-12-05` and `2026-12-07`) side by side to lock down V2 **overall review/audit logic** (eliminating blind-market summaries, stale-item repetition, and formulaic counterarguments) and the **output report template** (single/multi-section cohesive summary grounded in daily bars and primary data).
- Then decide which market-depth data gaps (daily turnover, sector/constituent breakdown, announcement full-text summaries) to onboard next based on demonstrated sample gaps.
- Do **not** jump straight into heavy multi-model debate frameworks or complex governance state machines.

## 3. Explicitly Deferred to Post-MVP Blueprint Upgrade

- M3 live linked-correction (`supersedes`) drills and upgraded error-handling lifecycle
- Redesign of overall audit/review logic and report output architecture
- Prioritized data expansion (daily turnover `amount` unit verification, sector/constituent contribution, announcement full-text summaries, fund flow)
- Multi-model routing (only if later proven necessary by sample deficits)
- Heavy evaluation platforms and Web UI panels

## 4. P2 Backlog (Non-Blocking)

- **Resolved in PR #29 (from PR #26 review `01a247c0`).** `_assert_no_restricted_values` and `tests/product/test_gemini_brief.py` now cover restricted decimals after dotted prefixes and adjacent embedded evidence IDs in free text.
- **Model terminology / citation-scope tuning.** Revisit during the V2 prompt & audit logic redesign (e.g., handling `>6` clustered news items without losing evidence coverage; model financial terminology consistency if needed).
- **Lightweight frozen-sample regression evaluation** once the V2 audit/output schema is defined.

## 5. Historical Decisions, Removed Scope & Abandoned Routes (Do Not Reopen)

- **Telegram delivery & VPS deployment (`REMOVED`, `2026-12-07`)**: Permanently removed from `BLUEPRINT.md`, `AGENTS.md`, and project targets by user decision.
- **BaoStock / Tencent anonymous index probes (`P4B`, `P4D`, `P4T`)**: Closed with preserved receipts; do not reopen or reset quotas.
- **SEC EDGAR (`permanently_abandoned`)**: Returned `HTTP 403` after five P4LIVENEWS attempts plus one final P4FIRSTDATA retry. Do not reopen it.
- **P4FIRSTDATA closeout**: The one-use nine-request operation `p4firstdata-daily-20261205-v1` is complete and its allowance is closed (`docs/evidence/p4firstdata-observation.json`).
- **Windows AppContainer local 1.5B model isolation (`P4BLS`)**: Closed after 2 failed ACL reopen attempts (0 BLS requests, 0 model calls); networkless Linux VM remained design-only.
- **Per-package frozen-HEAD CI governance scripts**: Retired for new PRs in favor of historical regression against merged `7413f1b` plus the full offline product/governance test suites and `git diff --check`.
