# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-09
- **Current mainline base**: PR #37 merged on `origin/main` (`6b77611`).
- **Active PR**: Pending PR on branch `v2-live-daily-collector` — **V2 Live Daily Collector & Prompt Hardening**: adds `market_intelligence/v2_collect_daily.py` (strict-TLS + pinned public IP live market/news collection across `api.369.top`, SSE/SZSE exchange A-share turnover stats, dual-route `swsresearch` 31 SW L1 sectors with `history/` and post-close `sw_index`+`current/`, plus 3 verified Chinese fast-news feeds and one-shot `v2_daily` runner), fixes `v2_review.py` Role 1/Role 2 schema system prompt constraints exposed in live DeepSeek testing (`SW_*` sector codes and string-only `event_audit_notes`), and adds comprehensive offline unit/E2E negative coverage in `tests/product/test_v2_collect_daily.py`.
- **Current Stage Goal**: Merge the automated daily collector branch (`OFFLINE_VERIFIED` + isolated `2026-12-07` live smoke passed), then start the formal 3-consecutive-trading-day V2 post-close acceptance window from `2026-12-09` post-close (with real `T+1`/`T+3`/`T+5` backfill and operator sign-offs) to reach `USER_ACCEPTED` / V2 closeout.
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
| **V2-S1: Market Turnover & Sector Board Foundation** | `LIVE_FETCHED` (`3/3` benchmarks + `SSE_SZSE` + `31/31` SW L1 live-fetched in isolated `2026-12-07` smoke; local CSV/JSON table fallback retained) | `v2_market_ingest.py`, `v2_market_store.py`, and `v2_market_cli.py` merged in PR #31 (`2502b12`). Earlier PR #33 probe failed strict TLS against `swsresearch_sw_l1`; `v2_collect_daily.py` now constructs a strict TLS context (`CERT_REQUIRED`, `check_hostname=True`, Windows `CA` intermediate store with serverAuth trust) against `www.swsresearch.com` (`history/` primary route and `>=15:00:00` `sw_index` + `current/` fallback) paired with `api.369.top` benchmarks and official SSE/SZSE A-share turnover stats (`SSE_SZSE`), retaining `--market-input` local override fallback. Isolated `2026-12-07` live smoke fetched `3/3` benchmarks, `SSE_SZSE`, and `31/31` SW L1 sectors; `2026-12-08` remained blocked cleanly (`sws_not_available_or_not_post_close`) due to upstream SWS `history/` publication lag after `sw_index` rolled to `20261209`. |
| **V2-S2: High-Timeliness News & Dual-Timeline Event/Reminder Engine** | `LIVE_FETCHED` (`3/3` new Chinese catalyst sources live-probed in PR #33; offline cross-day engine merged in `1685280`) | `v2_event_ingest.py`, `v2_event_store.py`, and `v2_event_cli.py` merged in PR #32 (`1685280`). PR #33 (`v2-pr3-source-probe-v1`, `9/10` total requests, `0` LLM calls) fetched and parsed `20/20` items each from `sina_7x24_finance` (`exact_day=5`, `date_range=3`, `deadline=1`, `unresolved=11`), `eastmoney_fast_news` (`8/3/0/9`), and `wallstreetcn_lives` (`6/2/3/9`), persisting `60` normalized events into temporary external `V2EventStore`. Consecutive real cross-day reminder & cold-archive runs remain pending full V2 Stage 6 validation. |
| **V2-S3: 14 Deterministic Formulas & Pre-LLM `max_allowed_level` Gate** | `OFFLINE_VERIFIED` (Merged on `main` in PR #34 `6d3708a`; awaits live multi-day accumulation & S6 acceptance) | `v2_stage3_snapshot.py`, `v2_formulas.py`, `v2_adjudicator.py`, and `v2_formulas_cli.py` merged on `main`. Hand-calculated unit & negative suites verify F1–F14, short/long-window decoupling from day 6, `exclude_current_day` on F2/F8, F10 `< 0.85` stop & tie average rank, F13 post-`received_at` dual time gates, F14 optional macro isolation, and mandatory `L3` lock without dual evidence across both buy & sell legs. |
| **V2-S4: 4D Outbound Intersection & Lightweight 2-LLM + Adjudicator Orchestration** | `OFFLINE_VERIFIED` (Merged on `main` in PR #35 `5017f75`; real 2-LLM live run awaits `--allow-network` + authorized licenses & S6) | `v2_outbound.py`, `v2_role_budget.py`, `v2_free_text_guard.py`, `v2_review.py`, and `v2_review_cli.py` merged on `main`: full S1/S2 license collection for F10/streak, zero-POST `local_observe_only` fallback, upfront dual-role WAL budget & crash/retry gate (`<= 3` POSTs), isolated R1/R2 review, deterministic 5-step adjudicator, zero-card S5 payload compatibility, and untouched `research.safe_text`. |
| **V2-S5: Role 3 Minimal 5-Block Renderer & Context-Aware Zero-Source Guard** | `OFFLINE_VERIFIED` (Merged on `main` in PR #36 `46b174f`; consecutive live runs & V2 closeout signoff proceed under S6) | `v2_brief.py`, `v2_brief_guard.py`, `v2_brief_store.py`, and `v2_event_store.py` merged on `main`: shared normal/observe 5-block template, empty Block 2 hiding, landed retitled Block 5 dedup, context-aware attribution & anti-evasion guard, single-DB commit + crash replay recovery, `.eval.json` T+1/T+3/T+5 skeleton, and untouched V1 `research.safe_text`. |
| **V2-S6: End-to-End Negative Suite, Consecutive Live Forward Runs & V2 Sign-Off** | `OFFLINE_VERIFIED` (PR #37 merged; isolated `2026-12-07` live smoke `COMMITTED`; formal 3-day `USER_ACCEPTED` starts `2026-12-09` post-close) | `market_intelligence/v2_daily.py` and `tests/product/test_v2_stage6.py` merged on `main` (`6b77611`). On branch `v2-live-daily-collector`, `v2_collect_daily.py` integrates automated 3-table market + 3-source news collection with `v2_daily`, and `v2_review.py` prompts enforce strict JSON schema rules. In isolated non-CI temporary-workspace live smoke for `2026-12-07`, `v2_collect_daily run` completed `sws_history_l1` (`31/31` sectors, `SSE_SZSE`, `3/3` benchmarks), `3/3` Chinese fast-news feeds (`60` items), `dual_llm_adjudicated` (`posts_claimed=2`), and `COMMITTED` 5-block brief output. `2026-12-08` formal capture aborted cleanly without state pollution (`sws_not_available_or_not_post_close`) due to upstream SWS `history/` delay; the formal 3-consecutive-trading-day V2 acceptance run begins `2026-12-09` post-close. |

### Preserved V1 Live Reference Notes (`2026-12-05` & `2026-12-07`)

- **Frozen `2026-12-05` capture (`p4firstdata-daily-20261205-v1`)**: Completed 9/9 requests (`docs/evidence/p4firstdata-observation.json`); three `2026-12-04` index closes `LIVE_VERIFIED`; 4/4 primary news sources (`cninfo_disclosure` 30, `fed_press` 15, `hkex_news` 10, `nvidia_ir` 20) and 2/2 BLS series succeeded.
- **`2026-12-07` post-close capture (`daily-brief-2026-12-07-v1`)**: Executed 7/7 requests via `trading_day_brief.py` (`market_status = PASS` 6/6, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2). Minor `0.001`–`0.002` cross-day close rounding drift was observed between the two captures and must be logged in V2-S1 cross-day audit records.

## 3. Immediate Next Step: Live Consecutive Post-Close Validation & V2 Sign-Off

- **Engineering Track Complete (`V2-S0`..`V2-S6` + `v2_collect_daily` `OFFLINE_VERIFIED`)**: All V2 code packages and the automated daily collector (`v2_collect_daily.py`) are implemented and offline-verified with `0` V1 regression.
- **Remaining Business Sign-Off Before `V2 Closeout` (`USER_ACCEPTED`)**: Starting at `2026-12-09` post-close, execute at least 3 consecutive trading-day runs via `v2_collect_daily run --allow-network` in the isolated V2 external workspace under frozen `thresholds_sha256` (`7f3aeff22eb54fbbc5f55725bf1863b04413a84158a1c135690349e5cf6564ca`), backfill matured `T+1`/`T+3`/`T+5` outcomes, record explicit operator sign-offs via `v2_daily signoff`, and confirm `v2_closeout_ready = true` via `v2_daily summary`.

## 4. P2 Backlog (Non-Blocking)

- **Resolved in PR #29**: `_assert_no_restricted_values` regex hardening for dotted prefixes and inline evidence IDs.
- **Stage 5 & 6 independent blind review**: Covered in PR #37 (`6b77611`) via full E2E negative matrix and focused read-only Codex blind review (`0` P0s; single-operator CLI `signoff`/`backfill` concurrency retained as non-blocking P2).
- **Automated collector (`v2-live-daily-collector`) independent blind review**: Read-only Codex review (`consult_codex`) returned `PASS` (`0` P0s, `0` remaining P1s after fixing fail-closed default policy / upstream `--market-input` license intersection / paired rollback writes / strict TLS / wire-sanitizer & Role 1-2 prompt rules). Retained non-blocking P2: `v2_collect_daily plan` operates without loading `calendar.json` so `--prev-trade-date` accepts any earlier date in planning mode (actual collection/run strictly enforces adjacent trading days against the calendar).
- **Model terminology / `>6` clustered news handling**: Address in live post-close calibration if encountered after V2 baseline closeout.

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
