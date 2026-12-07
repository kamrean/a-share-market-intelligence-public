# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-08
- **Current mainline base**: PR #31 merged on `origin/main` (`2502b12`).
- **Active PR**: PR #32 (`v2-stage2-event-engine`) — **Hybrid Plan PR 2 (`V2-S2` Offline Dual-Timeline Event Foundation = `OFFLINE_VERIFIED`)**: implement dual-timeline event ingestion & read-only V1 4-source bridge (`market_intelligence/v2_event_ingest.py`), transactional WAL store with 3-day cooldown / day-6 expiration / cold archive (`market_intelligence/v2_event_store.py`), and CLI (`market_intelligence/v2_event_cli.py`) with 0 external HTTP requests.
- **Current Stage Goal**: V1 MVP (`BLUEPRINT.md`), V2 Stage 0 (`2c31f2c`), and Hybrid PR 1 (`V2-S1` offline market table foundation at `2502b12`) are merged on `main`. Executing Hybrid Plan PR 2 (`V2-S2` 4-source dual-timeline event/cooldown/archive foundation, current PR #32), paving the way for Hybrid PR 3 unified online source validation.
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

## 1. Real Business Milestone Track (V1 MVP Baseline Closed Out at `2274cf8`)

| Milestone | Status | Real Evidence & Honest Assessment |
| --- | --- | --- |
| **V1 M1: Real A-share core data** | `LIVE_VERIFIED` (three `2026-12-04` index closes) / `LIVE_FETCHED` (`2026-12-07` 7/7 live capture, primary news, BLS macro) | Operator verified the three `2026-12-04` closes against exchange publications. On `2026-12-07` post-close, `trading_day_brief.py` executed a real 7/7 `official_https` capture (`daily-brief-2026-12-07-v1`, `market_status = PASS` 6/6 cells, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2, turnover `amount` disabled). Daily turnover, sector gains/turnover, and fund flow remained post-MVP V2 gaps. |
| **V1 M2 / Core MVP (`research_mvp_complete`)** | `USER_ACCEPTED` (**MVP Closed Out**) | Verified twice end-to-end in `official_https` mode with DeepSeek (`deepseek-chat`): (1) frozen `2026-12-05` run (`3197`/`1903`/`5100` tokens, 8 claims, legacy Markdown SHA-256 `5d99ccd54c507310af819beae6585693883aa450e5f280da9c19f529edde6f75`, `USER_ACCEPTED`); (2) `2026-12-07` post-close capture + clean-template DeepSeek run (`3185`/`1433`/`4618` tokens, 8 claims, clean Markdown SHA-256 `c973fb201aac0d878ea0fa422a99bef09ead51cf31a7a20811ca39d347d1b5eb`, structured JSON SHA-256 `60b82a0fa6bd91baf60251f39b73f7a995af7a058ee111822b3d224f144c69d2`, `USER_ACCEPTED` on `2026-12-07`). |
| **V1 M3: Linked corrections (`supersedes`)** | `OFFLINE_VERIFIED` / `DEFERRED` | `PrivateCorrectionLedger` and `gemini_brief correct` are offline-tested (`tests/product/test_gemini_brief.py`), and `register_brief` is verified against both clean (`2026-12-07`) and legacy (`2026-12-05`) real briefs in temporary stores. Live M3 drills remain `0` (`controlled_drill = 0`, `real_market_correction = 0`). |
| **Former M4/M5/M6: Telegram delivery, VPS deployment & 10-day phone window** | `REMOVED` | Permanently removed from `BLUEPRINT.md`, `BLUEPRINT_V2.md`, and `AGENTS.md` on `2026-12-07` by user decision. |

## 2. V2 Stage Delivery Track (`BLUEPRINT_V2.md`, Stages 0–6)

| Package / Stage | Status | Real Evidence & Honest Assessment |
| --- | --- | --- |
| **V2-S0: Blueprint v2, `AGENTS.md` Rewrite & Frozen Contracts** | `USER_ACCEPTED` (Merged on `main` in PR #30 `2c31f2c`) | `BLUEPRINT_V2.md`, updated `AGENTS.md`, `contracts/v2_sector_taxonomy.toml` (31 SW L1 sectors, 3 A-share benchmarks, no KOSPI/SP500), `contracts/v2_global_contract.toml` (14 formulas, L1–L5 rules, 3-day cooldown, 4D outbound policy, stop-loss caps), and `market_intelligence/v2_contracts.py` verified on Ubuntu & Windows CI and merged. |
| **V2-S1: Market Turnover & Sector Board Foundation** | `OFFLINE_VERIFIED` (Hybrid PR 1 merged on `main` in PR #31 `2502b12`; online adapters pending PR 3) | Implemented `v2_market_ingest.py`, `v2_market_store.py`, and `v2_market_cli.py`, verified on Ubuntu & Windows CI (`tests/product/test_v2_market.py`, 0 HTTP requests) and merged. Candidate online adapters & live coverage verification remain scheduled for Hybrid PR 3. |
| **V2-S2: High-Timeliness News & Dual-Timeline Event/Reminder Engine** | `OFFLINE_VERIFIED` (Hybrid PR 2 / PR #32 offline foundation; new Chinese sources pending PR 3) | Implemented `v2_event_ingest.py` (timezone-aware deterministic date parsing, fuzzy-date isolation, 4-tuple canonical dedup key, read-only V1 4-source bridge), `v2_event_store.py` (WAL SQLite store, read-only `due` + idempotent `ack`, 3-calendar-day cooldown + last-trading-day fallback, day-6 `expired_unverified` pruning, cold archive lookup & point-in-time `as_of` replay), and `v2_event_cli.py`, all offline-verified (`tests/product/test_v2_events.py`, 0 HTTP requests). Adding 2–3 high-timeliness Chinese catalyst sources stays open until Hybrid PR 3. |
| **V2-S3: 14 Deterministic Formulas & Pre-LLM `max_allowed_level` Gate** | `NOT_STARTED` | Awaits S1 and S2; implements short/long-window decoupling and dual-evidence gate (`L3` failsafe). |
| **V2-S4: 4D Outbound Intersection & Lightweight 2-LLM + Adjudicator Orchestration** | `NOT_STARTED` | Awaits S3; implements pre-run 4D intersection, upfront risk budget reservation, Analyst LLM + isolated Risk LLM + deterministic adjudicator + isolated V2 free-text guard. |
| **V2-S5: Role 3 Minimal 5-Block Renderer & Context-Aware Zero-Source Guard** | `NOT_STARTED` | Awaits S4 and S2 reminder writeback; renders unnumbered 5-block brief and atomic `run_id` private provenance ledger. |
| **V2-S6: End-to-End Negative Suite, Consecutive Live Forward Runs & V2 Sign-Off** | `NOT_STARTED` | Awaits S5; requires frozen-threshold consecutive post-close A-share live runs, T+1/T+3/T+5 tracking, and user acceptance in `.eval.json`. |

### Preserved V1 Live Reference Notes (`2026-12-05` & `2026-12-07`)

- **Frozen `2026-12-05` capture (`p4firstdata-daily-20261205-v1`)**: Completed 9/9 requests (`docs/evidence/p4firstdata-observation.json`); three `2026-12-04` index closes `LIVE_VERIFIED`; 4/4 primary news sources (`cninfo_disclosure` 30, `fed_press` 15, `hkex_news` 10, `nvidia_ir` 20) and 2/2 BLS series succeeded.
- **`2026-12-07` post-close capture (`daily-brief-2026-12-07-v1`)**: Executed 7/7 requests via `trading_day_brief.py` (`market_status = PASS` 6/6, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2). Minor `0.001`–`0.002` cross-day close rounding drift was observed between the two captures and must be logged in V2-S1 cross-day audit records.

## 3. Immediate Next Stage: Hybrid Plan Execution (`V2-S1` -> `V2-S2` -> Unified Source Expansion)

- **User-approved route (`2026-12-07`): Hybrid 3-PR Plan** following PR #30 (`2c31f2c`):
  1. **PR 1 (`V2-S1`, merged in PR #31 `2502b12`)**: Offline daily market/sector ingestion, unit/coverage validation, WAL store, and `import`/`show` CLI (`0` external requests).
  2. **PR 2 (`V2-S2`, current PR #32)**: Offline dual-timeline event, 3-calendar-day cooldown reminder (`due` read-only / `ack` idempotent write), day-6 `expired_unverified` pruning, and cold archive built over existing 4-source outputs (`0` external requests).
  3. **PR 3 (Unified Online Expansion, next after PR #32)**: With explicit non-CI `--allow-network` authorization, evaluate up to 2 candidate market sources and 2–3 high-timeliness Chinese news sources (recommended initial probe ceiling `<= 10` requests total), keeping §5.7 stop-loss fallback to the local daily table active.

## 4. P2 Backlog (Non-Blocking)

- **Resolved in PR #29**: `_assert_no_restricted_values` regex hardening for dotted prefixes and inline evidence IDs.
- **Model terminology / `>6` clustered news handling**: Address in V2 Stage 4 Analyst/Risk prompts and structured extraction.
- **Frozen-sample regression evaluation**: Revisit during V2 Stage 6 end-to-end negative and forward-tracking test suite.

## 5. Historical Decisions, Removed Scope & Abandoned Routes (Do Not Reopen)

- **KOSPI / SP500 optional background benchmark tracking (`REMOVED`, V2 `BLUEPRINT_V2.md`)**: Formally removed from V2 benchmark contracts; `000001.SH`, `399001.SZ`, and `399006.SZ` remain fixed.
- **Legacy `BLUEPRINT.md` (`ARCHIVED`, PR #29 `2274cf8`)**: Frozen read-only as V1 MVP closeout record; active development follows `BLUEPRINT_V2.md`.
- **Legacy `research.safe_text` (`FROZEN`, V1 Baseline)**: Kept untouched to preserve V1 regression compatibility; V2 uses an isolated free-text guard alongside enum `L1`–`L5`.
- **Telegram delivery & VPS deployment (`REMOVED`, `2026-12-07`)**: Permanently removed from `BLUEPRINT_V2.md`, `BLUEPRINT.md`, `AGENTS.md`, and project targets by user decision.
- **BaoStock / Tencent anonymous index probes (`P4B`, `P4D`, `P4T`)**: Closed with preserved receipts; do not reopen or reset quotas.
- **SEC EDGAR (`permanently_abandoned`)**: Returned `HTTP 403` across P4LIVENEWS and P4FIRSTDATA retries; do not reopen.
- **P4FIRSTDATA closeout**: One-use nine-request capture completed and closed.
- **Windows AppContainer local 1.5B model isolation (`P4BLS`)**: Closed after 2 failed ACL attempts.
- **Per-package frozen-HEAD CI governance scripts**: Retired in favor of `7413f1b` `P4LIVENEWS` regression, full offline product tests, and `git diff --check`.
