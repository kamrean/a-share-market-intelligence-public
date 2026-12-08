# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-08
- **Current mainline base**: PR #33 merged on `origin/main` (`e33328c`).
- **Active PR**: PR #34 (`v2-stage3-formulas-adjudicator`) — **V2 Stage 3 (`V2-S3` 14 Deterministic Formulas & Pre-LLM Adjudicator)**: pure offline read-only engine implementing all 14 frozen formulas with component-level cold-start decoupling, Formula 13 dual time gates (`> received_at` session open & `<= as_of_utc` close), single-dimension price-volume collapse, and pre-LLM `max_allowed_level` (`L1`–`L5`, mandatory `L3` failsafe).
- **Current Stage Goal**: Complete V2 Stage 3 deterministic formula & adjudication foundation (`0` external requests, `0` LLM calls) and hand over to **V2 Stage 4 (4D outbound intersection & 2-LLM lightweight orchestration)**.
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
| **V2-S1: Market Turnover & Sector Board Foundation** | `OFFLINE_VERIFIED` (Online candidates stopped by §5.7; finalized on local CSV/JSON daily table + `api.369.top` closes) | `v2_market_ingest.py`, `v2_market_store.py`, and `v2_market_cli.py` merged in PR #31 (`2502b12`). In PR #33 bounded `pinned_https` probe (`docs/evidence/v2-pr3-source-probe.json`), `swsresearch_sw_l1` failed strict TLS (`CERTIFICATE_VERIFY_FAILED`) and `eastmoney_market_board` returned `HTTP 302` (`http_redirect_302`). Per `BLUEPRINT_V2.md §5.7`, stopped after 2 candidates and finalized `local_daily_table_import` for daily SW L1 turnover/returns (manual daily export/table import required for real sessions until another explicitly authorized compliant feed is evaluated). |
| **V2-S2: High-Timeliness News & Dual-Timeline Event/Reminder Engine** | `LIVE_FETCHED` (`3/3` new Chinese catalyst sources live-probed in PR #33; offline cross-day engine merged in `1685280`) | `v2_event_ingest.py`, `v2_event_store.py`, and `v2_event_cli.py` merged in PR #32 (`1685280`). PR #33 (`v2-pr3-source-probe-v1`, `9/10` total requests, `0` LLM calls) fetched and parsed `20/20` items each from `sina_7x24_finance` (`exact_day=5`, `date_range=3`, `deadline=1`, `unresolved=11`), `eastmoney_fast_news` (`8/3/0/9`), and `wallstreetcn_lives` (`6/2/3/9`), persisting `60` normalized events into temporary external `V2EventStore`. Consecutive real cross-day reminder & cold-archive runs remain pending full V2 Stage 6 validation. |
| **V2-S3: 14 Deterministic Formulas & Pre-LLM `max_allowed_level` Gate** | `OFFLINE_VERIFIED` (14 hand-calculated formulas, cold-start decoupling, F13 dual time gates, buy/sell dual-evidence & L3 failsafes; awaits live multi-day accumulation & S6 acceptance) | `v2_stage3_snapshot.py`, `v2_formulas.py`, `v2_adjudicator.py`, and `v2_formulas_cli.py` implemented read-only on S1/S2 stores (`0` external requests, `0` LLM calls). Hand-calculated unit & negative suites in `tests/product/test_v2_formulas.py` verify F1–F14, short/long-window decoupling from day 6, `exclude_current_day` on F2/F8, F10 `< 0.85` stop & tie average rank, F13 post-`received_at` dual time gates, F14 optional macro isolation, and mandatory `L3` lock without dual evidence across both buy & sell legs. Continuous post-close multi-day real-data evaluation remains pending Stage 6. |
| **V2-S4: 4D Outbound Intersection & Lightweight 2-LLM + Adjudicator Orchestration** | `NOT_STARTED` | Awaits S3; implements pre-run 4D intersection, upfront risk budget reservation, Analyst LLM + isolated Risk LLM + deterministic adjudicator + isolated V2 free-text guard. |
| **V2-S5: Role 3 Minimal 5-Block Renderer & Context-Aware Zero-Source Guard** | `NOT_STARTED` | Awaits S4 and S2 reminder writeback; renders unnumbered 5-block brief and atomic `run_id` private provenance ledger. |
| **V2-S6: End-to-End Negative Suite, Consecutive Live Forward Runs & V2 Sign-Off** | `NOT_STARTED` | Awaits S5; requires frozen-threshold consecutive post-close A-share live runs, T+1/T+3/T+5 tracking, and user acceptance in `.eval.json`. |

### Preserved V1 Live Reference Notes (`2026-12-05` & `2026-12-07`)

- **Frozen `2026-12-05` capture (`p4firstdata-daily-20261205-v1`)**: Completed 9/9 requests (`docs/evidence/p4firstdata-observation.json`); three `2026-12-04` index closes `LIVE_VERIFIED`; 4/4 primary news sources (`cninfo_disclosure` 30, `fed_press` 15, `hkex_news` 10, `nvidia_ir` 20) and 2/2 BLS series succeeded.
- **`2026-12-07` post-close capture (`daily-brief-2026-12-07-v1`)**: Executed 7/7 requests via `trading_day_brief.py` (`market_status = PASS` 6/6, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2). Minor `0.001`–`0.002` cross-day close rounding drift was observed between the two captures and must be logged in V2-S1 cross-day audit records.

## 3. Immediate Next Stage: V2 Stage 4 Planning (4D Outbound Policy & Lightweight 2-LLM Orchestration)

- **V2 Stage 3 Status (`OFFLINE_VERIFIED` in PR #34)**: S0/S1/S2/S3 now deliver frozen contracts, local & live event ingestion, and all 14 deterministic formulas with pre-LLM `max_allowed_level` locks.
- **Next Milestone (`V2-S4`)**: Implement pre-run 4D outbound allowlist intersection (tracing derived formula upstream licenses with `local_observe_only` deadlock fallback), upfront SQLite role budget reservation (Analyst + isolated Risk Reviewer), post-LLM deterministic 5-step adjudicator, and isolated V2 free-text guard (leaving V1 `research.safe_text` untouched) per the Stage 4 dual-AI decision card accompanying PR #34.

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
