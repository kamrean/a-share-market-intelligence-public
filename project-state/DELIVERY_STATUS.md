# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last Calibrated**: 2026-12-05
- **Baseline Commit**: `7413f1b988f1ec3648d1dc792f3d51f4279683e4` (PR #23 merged on `main`)
- **Current Stage Goal**: Produce the **first local three-part A-share daily brief** using real data and a single real model, complete human evidence verification, preserve compliant evaluation samples/human verdicts/failure cases, and distinguish any controlled correction drill from real market corrections.
- **Work-Package Scope Lock**: Once approved, lock scope to the named files and acceptance criteria; record non-blocking findings in the P2 backlog instead of expanding active scope.

## Unified Status Legend

- `NOT_STARTED`: Not yet implemented.
- `OFFLINE_VERIFIED`: Offline unit/negative tests pass on authored fixtures.
- `LIVE_FETCHED`: Real external data fetched/parsed successfully; accuracy or research value not yet verified.
- `LIVE_VERIFIED`: Real data or runtime behavior verified against explicit acceptance criteria.
- `USER_ACCEPTED`: Real end-to-end deliverable reviewed and accepted by the user.
- `BLOCKED`: Explicit unresolved blocker prevents progression.

## 1. Real Business Milestone Track

| Milestone | Status | Real Evidence & Honest Assessment |
| --- | --- | --- |
| **M1: Real A-share core data** | `LIVE_FETCHED` *(not yet `LIVE_VERIFIED` / `USER_ACCEPTED`)* | **369 three-index daily archive**: offline adapter (`P4KEY` #19) and brief gate (`P4IDX` #20) merged; local closeout `369-archive-20261130` Pass 1 (`2026-12-01T07:38:13.591892+00:00`, recorded in `docs/CONSTRUCTION_LOG.md`, sanitized receipt SHA-256 `a80167673963867d3c5dd072b924d716610ab8fe3770e18c5c696a888f6bd41f`) obtained **6/6** post-close cells (`2026-11-27`, `2026-11-30`), proving **interface connectivity & fetch (`LIVE_FETCHED`)**, while official publisher comparison remains **0/6 (`NOT_COMPARED`)** so numerical accuracy is **not yet `LIVE_VERIFIED`** and report usefulness is **not yet `USER_ACCEPTED`**. **Primary news (`P4LIVENEWS` #23, `docs/reviews/p4livenews-validation.json`)**: `cninfo_disclosure` (30 fresh), `fed_press` (20 accepted / 14 fresh), and `hkex_news` (50 accepted / 10 fresh) succeeded in 1 attempt each (**`LIVE_FETCHED`** & parsed); research usefulness for an A-share daily brief is **not yet `USER_ACCEPTED`**. |
| **M2: First local real-data + real-model daily brief** | `NOT_STARTED` | `research.py` currently accepts `synthetic_test` only; real model calls = 0; dated real end-to-end briefs = 0. Highest current priority. |
| **M3: Error handling & linked corrections** | `OFFLINE_VERIFIED` | Offline append-only ledger and `supersedes` correction semantics verified on synthetic fixtures; real-run controlled correction drill and real market correction event = 0. |
| **M4: Private phone delivery (Telegram)** | `NOT_STARTED` | Deferred until M2 first real local brief passes human review. |
| **M5: Unattended VPS deployment** | `NOT_STARTED` | Deferred beyond M2–M4. |
| **M6: 10 consecutive trading days real run** | `NOT_STARTED` | Long-term North Star target; faults and corrections during run are recorded honestly rather than resetting the window. |
| **M7: Evidence-backed iterative optimization** | `NOT_STARTED` | Starts after collecting real evaluation samples, human verdicts, and failure cases from M2 onward. |

## 2. Current Blockers

1. **Same-`as_of` real input alignment**: Historical 369 observations (`2026-11-27` / `2026-11-30`) and PR #23 news probes (`2026-12-04`) come from different dates and cannot establish a single trading day's same-`as_of` market snapshot (still-valid historical evidence may support dated background claims, not substitute for a same-day market snapshot); the first real brief needs either an operator-supplied same-`as_of` compliant snapshot or a minimal explicitly authorized fetch (do not assume a full unified ingestion framework is required first).
2. **Real single-model binding & data-use boundary**: Needs an approved OpenAI-compatible model endpoint/budget cap and explicit separation keeping raw 369 price levels and restricted raw payloads in local private storage while only approved factual summaries and evidence IDs leave to the model.
3. **Next work-package decision**: Deferred to the user's consolidated review after main construction coordination; no product code starts until approved.

## 3. Explicitly Deferred Until After M2 Human Acceptance

- Multi-model routing and cross-model debate
- Onboarding additional new data sources
- Generic multi-provider model abstraction framework
- Large-scale new offline test/fixture expansion
- Local small-model OS/VM isolation environments
- Web UI / dashboard panels
- Heavy evaluation platforms (retain lightweight compliant eval samples, human verdicts, and failure logs locally starting from the first real run instead)

## 4. P2 Backlog (Non-Blocking)

- Guard `index_brief_369.py` / new live runner against `official_comparison == "MISMATCH"` passing `market_status=PASS` (elevate to P1 inside M2 work package).
- Add lightweight frozen-sample regression evaluation (e.g., Promptfoo) only after human review of the first real brief reveals recurring error classes.
- Evaluate Telegram delivery resilience and VPS monitoring once M2–M3 succeed locally.

## 5. Historical Decisions & Abandoned Routes (Do Not Reopen)

- **BaoStock / Tencent anonymous index probes (`P4B`, `P4D`, `P4T`)**: Closed with preserved receipts; do not reopen or reset quotas.
- **BLS Macro / SEC EDGAR / NVIDIA IR (`P4LIVENEWS` #23)**: Exhausted 5 attempts each (`403` / empty feed) and circuit-broken (`abandoned_after_5_attempts`).
- **Windows AppContainer local 1.5B model isolation (`P4BLS`)**: Closed after 2 failed ACL reopen attempts (0 BLS requests, 0 model calls); networkless Linux VM remained design-only (`READY FOR CONTRACT ONLY`).
- **Per-package frozen-HEAD CI governance scripts**: Retired for new PRs in favor of historical regression against merged `7413f1b` plus the full offline product/governance test suites and `git diff --check`.
