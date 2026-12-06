# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-06
- **Current mainline base**: PR #25 merged on `origin/main` (`465e7946f8a7a889b451ca7a2b14d6832d46dad3`), including PR #24 (`1dc6ecb`).
- **Active PR**: M2 Hybrid Gemini Brief (`stage8-m2-gemini-brief`).
- **Current Stage Goal**: Produce the **first local three-part A-share daily brief** using real data and a single real model, complete human evidence verification, preserve compliant evaluation samples/human verdicts/failure cases, and distinguish any controlled correction drill from real market corrections.
- **Work-Package Scope Lock**: Once approved, lock scope to the named files and acceptance criteria; record non-blocking findings in the P2 backlog instead of expanding active scope.

## Unified Status Legend

- `NOT_STARTED`: Not yet implemented.
- `IN_PROGRESS`: Work has begun and milestone acceptance is pending.
- `OFFLINE_VERIFIED`: Offline unit/negative tests pass on authored fixtures.
- `LIVE_FETCHED`: Real external data fetched/parsed successfully; accuracy or research value not yet verified.
- `LIVE_VERIFIED`: Real data or runtime behavior verified against explicit acceptance criteria.
- `USER_ACCEPTED`: Real end-to-end deliverable reviewed and accepted by the user.
- `BLOCKED`: Explicit unresolved blocker prevents progression.

## 1. Real Business Milestone Track

| Milestone | Status | Real Evidence & Honest Assessment |
| --- | --- | --- |
| **M1: Real A-share core data** | `LIVE_VERIFIED` (three `2026-12-04` index closes) / `LIVE_FETCHED` (4 primary news sources and 2 BLS macro series) | The operator verified the three closes against exchange publications. Daily turnover, sector and constituent contribution, and fund flow remain gaps. |
| **M2: First local real-data + real-model daily brief** | `IN_PROGRESS` | The PR handoff records implementation and offline verification of the hybrid brief. Real product Gemini calls remain **0**. The first product Gemini brief and per-claim human acceptance are pending. |
| **M3: Error handling & linked corrections** | `OFFLINE_VERIFIED` | Synthetic fixtures cover the append-only ledger and linked corrections. Real-run controlled drills and observed market corrections both stand at zero. |
| **M4: Private phone delivery (Telegram)** | `NOT_STARTED` | Telegram is deferred to the final delivery step at M4, after local brief review and correction validation. |
| **M5: Unattended VPS deployment** | `NOT_STARTED` | Authorized scheduled operation on a VPS is deferred to M5. |
| **M6: 10 consecutive trading days real run** | `NOT_STARTED` | The 10-trading-day phone delivery window has yet to begin. Record faults and corrections throughout the window. |
| **M7: Evidence-backed iterative optimization** | `NOT_STARTED` | Use real-run evaluation samples, human verdicts and failure records to choose improvements. |

### M1 capture and verification

- P4FIRSTDATA completed `operation_id = p4firstdata-daily-20261205-v1` using **9/9 requests**. The sanitized receipt is `docs/evidence/p4firstdata-observation.json` (SHA-256 `9abd9dccd640ec384d48cc8013eddf43f2498fcdab1a478c980389fda6b99e5c`).
- **369 three-index archive.** The capture obtained **6/6 cells** across `2026-12-03` and `2026-12-04` with `market_status = PASS`. The receipt records `official_comparison = NOT_COMPARED`. The operator subsequently compared the three `2026-12-04` closes with official exchange published closes and confirmed exact agreement. Only those three closes are `LIVE_VERIFIED`. The `2026-12-03` closes remain `LIVE_FETCHED`. The adapter in `data369_daily.py` requests `fields=date,close` only. Daily turnover, sector and constituent attribution, and fund flow (`null`) remain gaps.
- **Same-`as_of` primary news.** With `news_status = PASS`, **4/4 primary news sources** were `LIVE_FETCHED`. Fresh item counts were 30 for `cninfo_disclosure`, 15 for `fed_press`, 10 for `hkex_news` and 20 for recovered `nvidia_ir`. NVIDIA had 0 out-of-scope items.
- **BLS macro sidecar.** The keyless BLS v1 JSON API recovered `bls_macro`. Both monthly series met the two-calendar-month freshness bound (**2/2** `macro_data_verified`). `CUUR0000SA0` is US CPI-U for All Urban Consumers, unadjusted (1982–84=100). `CES0000000001` is US Total Nonfarm Payrolls, seasonally adjusted (thousands). Both count solely as macro data.
- **SEC EDGAR.** The final one-attempt retry returned `HTTP 403`. The `sec_edgar` outcome is `permanently_abandoned` and does not block M1 or M2.

### M2 local brief and operator review

The operator reviewed the private deterministic three-part real-data brief and
an interactive `gpt-6.2-astra` draft (trial `01a24461-1bf9-71c1-927c-566fe0fa4b89`).
The deterministic brief's receipt records
`local_brief_sha256 = ddf52f56d69e18ef8a96bdafbf5b9739ad0bb3fd44ffb6c1c9ce63f6c0194713`.

- `market_intelligence/gemini_brief.py` adds a standard-library Gemini REST adapter. Its strict Red Line 2 outbound allowlist excludes raw 369 price levels. A standalone, single-table SQLite ledger enforces the call budget, and a `FORBIDDEN` guard rejects trade instructions.
- Parts 1–2 are rendered deterministically in Chinese. They omit verbose `api.369.top` and `NOT_COMPARED` boilerplate and label the BLS series 美国城市全体消费者物价指数 (US CPI-U) and 美国非农就业总人数 (US Total Nonfarm Payrolls). Offline `preview` shows the sanitized outbound content with **0 requests**. The adapter also supports private `.eval.json` evaluation samples.
- The full offline adapter suite is `tests/product/test_gemini_brief.py`. The P1 mismatch guard in `market_intelligence/index_brief_369.py` has regression coverage in `tests/product/test_index_brief_369.py`.

The host `GEMINI_API_KEY` is not yet set. The first product Gemini call and
per-claim human acceptance remain pending. Dated end-to-end live MVP runs remain **0/3**.

## 2. Current Blockers

**Resolved input alignment.** P4FIRSTDATA paired the `2026-12-04` market close
with same-`as_of` news in the `2026-12-05` capture.

1. **First product Gemini run and per-claim acceptance.** The adapter, privacy allowlist, budget ledger and operator formatting rules are implemented and verified offline. The operator must set `GEMINI_API_KEY` locally, review the sanitized outbound preview, explicitly run one authorized Gemini call, then check each substantive claim against its evidence IDs and record a verdict.
2. **Market depth requested by the operator.** The next package after M2 human acceptance covers daily turnover (成交额), sector and constituent contribution (行业及成分股贡献), and investigation of the `null` fund flow field for integration into future briefs.

## 3. Explicitly Deferred Until After M2 Human Acceptance

- Multi-model routing and cross-model debate
- Onboarding additional new data sources
- Generic multi-provider model abstraction framework
- Large-scale new offline test/fixture expansion
- Local small-model OS/VM isolation environments
- Web UI / dashboard panels
- Heavy evaluation platforms (retain lightweight compliant eval samples, human verdicts, and failure logs locally starting from the first real run instead)

## 4. P2 Backlog (Non-Blocking)

- **Resolved in this PR (P1 within M2).** `market_intelligence/index_brief_369.py` and `market_intelligence/gemini_brief.py` reject `official_comparison == "MISMATCH"` even when the input reports `market_status=PASS`.
- Add lightweight frozen-sample regression evaluation (e.g., Promptfoo) only after human review of the first real brief reveals recurring error classes.
- Evaluate Telegram delivery resilience and VPS monitoring once M2–M3 succeed locally.

## 5. Historical Decisions & Abandoned Routes (Do Not Reopen)

- **BaoStock / Tencent anonymous index probes (`P4B`, `P4D`, `P4T`)**: Closed with preserved receipts; do not reopen or reset quotas.
- **P4LIVENEWS / P4FIRSTDATA source decisions.** PR #23 circuit-broke `nvidia_ir`, `bls_macro` and `sec_edgar` after five attempts each. The operator authorized one final attempt per source in P4FIRSTDATA. `nvidia_ir` recovered (`live_verified`, 20 fresh items), as did `bls_macro` (`macro_data_verified`, two monthly series via the keyless BLS v1 JSON API). `sec_edgar` returned `HTTP 403` and is **permanently abandoned**. Do not reopen it.
- **P4FIRSTDATA closeout.** The one-use nine-request operation `p4firstdata-daily-20261205-v1` is complete and its allowance is closed. Alignment with PR #24 (`1dc6ecb`) retired the per-package `tools/governance_contract.py` script in favor of the lightweight CI workflow.
- **Windows AppContainer local 1.5B model isolation (`P4BLS`)**: Closed after 2 failed ACL reopen attempts (0 BLS requests, 0 model calls); networkless Linux VM remained design-only (`READY FOR CONTRACT ONLY`).
- **Per-package frozen-HEAD CI governance scripts**: Retired for new PRs in favor of historical regression against merged `7413f1b` plus the full offline product/governance test suites and `git diff --check`.
