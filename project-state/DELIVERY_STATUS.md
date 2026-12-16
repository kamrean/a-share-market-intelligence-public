# A-Share Real Delivery Status

Single source of truth for dynamic project progress, current stage focus,
deferred work, real run evidence, blockers, P2 backlog, and abandoned routes.
Update only this file when stage progress changes; keep permanent north star,
red lines, and milestone definitions in `AGENTS.md`.

- **Last updated**: 2026-12-12
- **Current mainline base**: PR #38 merged on `origin/main` (`7d0a8ad`).
- **Active PR**: Pending PR on branch `v2-closeout-status-update` — **V2 Baseline Closeout Status Update**: records formal 3-consecutive-trading-day V2 post-close live acceptance (`2026-12-08`..`2026-12-10`), `3/3` `dual_llm_adjudicated` `COMMITTED` runs under frozen `thresholds_sha256`, `3/3` operator `approved` sign-offs, and `v2_closeout_ready = true` (`V2-S6 = USER_ACCEPTED`).
- **Current Stage Goal**: V2 Baseline (`V2-S0`..`V2-S6`) has achieved `USER_ACCEPTED` (`v2_closeout_ready = true`). Transition to routine post-close daily operations to accumulate trading days beyond the 5-day short window and 20-day long window, unlocking indicator calculations and real directional-card `T+1`/`T+3`/`T+5` outcome tracking.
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
| **V2-S1: Market Turnover & Sector Board Foundation** | `LIVE_VERIFIED` (3 consecutive sessions `2026-12-08`..`2026-12-10` ingested with `3/3` benchmarks, `SSE_SZSE`, and `31/31` SW L1 coverage) | `v2_market_ingest.py`, `v2_market_store.py`, `v2_market_cli.py`, and automated collector `v2_collect_daily.py` (merged in PR #38 `7d0a8ad`) completed 3 consecutive formal post-close runs (`2026-12-08`..`2026-12-10`) via `sws_history_l1` (`31/31` SW L1 sectors, `coverage_ratio = 1`, `0` missing sectors) paired with `api.369.top` benchmarks (`3/3`) and official SSE/SZSE A-share turnover (`SSE_SZSE`), retaining `--market-input` local override fallback. |
| **V2-S2: High-Timeliness News & Dual-Timeline Event/Reminder Engine** | `LIVE_VERIFIED` (3 consecutive live sessions across `3/3` Chinese fast-news feeds with cross-day dedup & reminder ack progression) | `v2_event_ingest.py`, `v2_event_store.py`, and `v2_event_cli.py` (merged in `1685280`) verified across 3 formal consecutive runs (`2026-12-08`..`2026-12-10`): `3/3` fast-news feeds (`sina_7x24_finance`, `eastmoney_fast_news`, `wallstreetcn_lives`, `20/20` items each per collection) executed cleanly with cross-day duplicate evidence deduplication, lifecycle progression (`moved_to_awaiting`), and sequential `acked_reminders` delivery. |
| **V2-S3: 14 Deterministic Formulas & Pre-LLM `max_allowed_level` Gate** | `LIVE_VERIFIED` (3-session formal live runs verified cold-start `L3` lock; `>=5`-day indicators await continued trading sessions) | `v2_stage3_snapshot.py`, `v2_formulas.py`, `v2_adjudicator.py`, and `v2_formulas_cli.py` executed across 3 formal post-close runs (`2026-12-08`..`2026-12-10`) with `0` calendar gaps and strict point-in-time cutoff isolation. Cold-start `<5`-day runs locked to `L3` observe per frozen contract; short (`5`-day) and long (`20`-day) window indicators and directional card rules will activate organically as routine live sessions accumulate. |
| **V2-S4: 4D Outbound Intersection & Lightweight 2-LLM + Adjudicator Orchestration** | `LIVE_VERIFIED` (`3/3` consecutive `dual_llm_adjudicated` runs, `posts_claimed = 2`, `0` degraded observe fallbacks) | `v2_outbound.py`, `v2_role_budget.py`, `v2_free_text_guard.py`, `v2_review.py` (hardened in PR #38 `7d0a8ad`), and `v2_review_cli.py` completed 3 consecutive live runs (`2026-12-08`..`2026-12-10`) with upstream license intersection enforced, `posts_claimed = 2` per run (`<= 3` cap), `0` `local_observe_only` fallbacks, and real catalyst/sector triage once within active `as_of_utc`. |
| **V2-S5: Role 3 Minimal 5-Block Renderer & Context-Aware Zero-Source Guard** | `LIVE_VERIFIED` (`3/3` consecutive `COMMITTED` 5-block briefs with `eval.json` & companion `eval_outcomes.json`) | `v2_brief.py`, `v2_brief_guard.py`, `v2_brief_store.py`, and `v2_event_store.py` passed zero-source guard checks across all 3 consecutive formal sessions (`2026-12-08`..`2026-12-10`), producing immutable `COMMITTED` 5-block Markdown briefs and companion evaluation records with `0` V1 regression. |
| **V2-S6: End-to-End Negative Suite, Consecutive Live Forward Runs & V2 Sign-Off** | `USER_ACCEPTED` (**V2 Baseline Closed Out** — `v2_closeout_ready = true` across `2026-12-08`..`2026-12-10`) | Formal V2 post-close acceptance verified across 3 consecutive trading days (`2026-12-08`, `2026-12-09`, `2026-12-10`) on merged PR #38 (`7d0a8ad`) under frozen `thresholds_sha256` (`7f3aeff22eb54fbbc5f55725bf1863b04413a84158a1c135690349e5cf6564ca`): `3/3` `dual_llm_adjudicated` + `COMMITTED` briefs, `0` degraded runs, `0` threshold mismatches, `0` window gaps, `3/3` operator `approved` sign-offs (`v2_daily signoff`), `v2_daily summary` confirmed `v2_closeout_ready = true`, and V1 external assets remain completely untouched. (Because the 3 cold-start days carried `0` directional cards under `<5`-day window rules, directional `T+1`/`T+3`/`T+5` hit-rate accumulation continues once subsequent live sessions cross `5`/`20` days.) |

### Preserved V1 Live Reference Notes (`2026-12-05` & `2026-12-07`)

- **Frozen `2026-12-05` capture (`p4firstdata-daily-20261205-v1`)**: Completed 9/9 requests (`docs/evidence/p4firstdata-observation.json`); three `2026-12-04` index closes `LIVE_VERIFIED`; 4/4 primary news sources (`cninfo_disclosure` 30, `fed_press` 15, `hkex_news` 10, `nvidia_ir` 20) and 2/2 BLS series succeeded.
- **`2026-12-07` post-close capture (`daily-brief-2026-12-07-v1`)**: Executed 7/7 requests via `trading_day_brief.py` (`market_status = PASS` 6/6, `news_status = PASS` 74 items across 4 sources, `bls_macro_reused = true` 2/2). Minor `0.001`–`0.002` cross-day close rounding drift was observed between the two captures and must be logged in V2-S1 cross-day audit records.

## 3. V2 Closeout Completed & Ongoing Operations

- **V2 Baseline Closed Out (`V2-S0`..`V2-S6` `USER_ACCEPTED`)**: All V2 engineering packages, automated collector integration (`v2_collect_daily.py`), offline test suites, and the required 3-consecutive-trading-day live post-close acceptance (`2026-12-08`, `2026-12-09`, `2026-12-10`) are completed with `v2_closeout_ready = true` under frozen `thresholds_sha256` (`7f3aeff22eb54fbbc5f55725bf1863b04413a84158a1c135690349e5cf6564ca`) and `0` V1 regression.
- **Ongoing Routine Operations**: Continue running `v2_collect_daily run --allow-network` post-close (and optionally `v2_daily signoff`) on subsequent trading days to accumulate beyond the 5-day short window and 20-day long window, activating sector technical indicators, directional L1–L5 cards, and real `T+1`/`T+3`/`T+5` outcome evaluation tracking.

## 4. P2 Backlog (Non-Blocking)

- **Resolved in PR #29**: `_assert_no_restricted_values` regex hardening for dotted prefixes and inline evidence IDs.
- **Stage 5 & 6 independent blind review**: Covered in PR #37 (`6b77611`) via full E2E negative matrix and focused read-only Codex blind review (`0` P0s; single-operator CLI `signoff`/`backfill` concurrency retained as non-blocking P2).
- **Automated collector (PR #38 `7d0a8ad`) independent blind review**: Read-only Codex review (`consult_codex`) returned `PASS` (`0` P0s, `0` remaining P1s). Retained non-blocking P2: `v2_collect_daily plan` operates without loading `calendar.json` so `--prev-trade-date` accepts any earlier date in planning mode (actual collection/run strictly enforces adjacent trading days against the calendar).
- **Live post-close transport ergonomics (`V2.1` candidate)**: Live probes observed occasional initial socket reset (`collect_connection_error`) on `www.szse.cn` that succeeds on retry, as well as upstream SWS `sw_index` holding `14:57:30` pre-close timestamps until evening `history/` publication; retain as non-blocking operational ergonomics for optional lightweight V2.1 follow-up if needed after routine operation matures.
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
