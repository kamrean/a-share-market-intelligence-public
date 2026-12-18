# Project Work Rules (V3 Charter)

## Active Blueprint, Dynamic State & Contracts

Before planning or proposing any work package, always read
`project-state/DELIVERY_STATUS.md` for dynamic stage status, active blockers,
real run evidence, P2 backlog, and closed routes. Do not duplicate dynamic
stage state here.

- **Active Blueprint**: `BLUEPRINT_V3.md` (`BLUEPRINT_V2.md` is frozen v2 baseline
  closed out and accepted in PR #39 at `be968e3`; `BLUEPRINT.md` is frozen v1
  historical reference only, closed out in PR #29 at `2274cf8`).
- **Frozen V2 & V3 Stage 0 Contracts**: `contracts/v2_sector_taxonomy.toml`,
  `contracts/v2_global_contract.toml`, `market_intelligence/v2_contracts.py`,
  `contracts/v3_extension.toml`, and `market_intelligence/v3_contracts.py`.
- **V3 North Star & Final Target**: Deliver a local, read-only, point-in-time
  replayable, single-command post-close Chinese A-share research, correction, and
  evaluation closed loop (`python -m market_intelligence.v3_daily run --allow-network`)
  under an isolated external `v3/` store (256 MiB SQLite cap) emitting a
  zero-source-noise 7-block daily brief (`block_1_market`, `block_2_macro_risk`,
  `block_3_today_events` [omitted when no severe event occurs],
  `block_4_sectors`, `block_5_top3_signals` [with deterministic Observe-Only
  1–3 constituent leader watchlist], `block_6_upcoming_events`,
  `block_7_tracking_corrections`) backed by V2 `F1–F14` + V3 `F15–F24` formulas,
  dual-source market fallback (`Tushare Pro` primary + isolated `AkShare` /
  existing `SWS·SSE·SZSE·369` fallback), lightweight 3-LLM orchestration
  (`Role 0 + Role 1 + Role 2`), 0-LLM shadow evaluation, and zero-source M3
  `supersedes` corrections.

## Official Core Product Feature & V3 Capabilities

- **Graded Self-Use Sector Signals (`L1`–`L5`) (`personal_graded_signals_allowed = true`)**:
  Personal graded sector buy/sell/observe direction signals (`L1 Strong Buy
  Reference`, `L2 Buy Reference`, `L3 Observe [default/failsafe]`, `L4 Sell /
  Avoid Reference`, `L5 Strong Sell / Strict Avoid Reference`) remain an official
  project feature. Directional signals strictly require deterministic formula +
  verified event **dual-evidence alignment**; multiple transforms of one
  price-volume input count as one algorithmic dimension; `F17`/`F18` event-study
  metrics must never double-count with `F13`; future reminders never count as
  realized evidence. Downgrades move strictly toward `L3` and never flip
  direction; `L4`/`L5` signify reduce/exit reference for holders and strict
  no-bottom-fishing avoidance for non-holders.
- **Controlled Observe-Only Constituent Watchlist (`constituent_watchlist_observe_only_allowed = true`)**:
  Approved `Top 3` sector cards may list `1–3` constituent leader candidates
  for **observation reference only** (`constituent_individual_signals_allowed = false`).
  Candidates must be deterministically selected in Python code from frozen
  point-in-time constituents (excluding ST, suspended, and illiquid stocks) —
  LLMs are forbidden from inventing stocks or tickers, and stock-level `L1`–`L5`
  ratings, price targets, or position sizing remain permanently banned.
  Structured 6-digit stock codes are permitted **only** inside Block 5's
  controlled watchlist sub-slot.
- **Dual-Source Market Fallback & Lightweight 3-LLM Orchestration**:
  Market ingestion follows Strategy 1 (`Tushare Pro` via strict-TLS stdlib HTTPS
  using `TUSHARE_TOKEN`, automatically falling back to isolated `AkShare` +
  existing token-free `SWS/SSE/SZSE/369` and local daily table fallback;
  `requirements-baostock.lock` stays untouched and CI executes with `0` network
  or token dependencies). Fixed-order orchestration runs isolated `Role 0`
  (Tier B triage into operator fast-confirm queue; never auto-confirming rumors)
  before `Role 1` and `Role 2`, bounded by `<= 5` POSTs per run and `<= 8` POSTs
  per day with upfront budget reservation for all roles.

## Permanent Non-Goals & Governance Model

- **Permanent Non-Goals**: Never build brokerage integration, automated order
  placement/execution, automated position sizing or portfolio control, public/paid
  advisory services, unattended **VPS deployment**, **Telegram delivery**,
  foreign **KOSPI / SP500** tracking, **`sec_edgar`**, or **Chinese announcement
  PDF full-text scraping** (consume CNINFO titles/metadata only and strip 6-digit
  stock codes prior to sector ingestion).
- **Minimal Governance & Lightweight Orchestration**: Never build heavy generic
  governance state machines, microservices, message queues, vector databases,
  complex RAG, or multi-round LLM debate loops. Govern V3 using contract scope
  lock + fixed-order Python pipeline + independent Codex review + offline
  dual-OS CI (`ubuntu-24.04`, `windows-2022`) + human merge (`main` remains
  protected; never auto-merge or force-push).

## V3 Operating Red Lines (10 Dual-Reviewed Hard Defenses)

- **Red Line 1 (Zero-Source 7-Block Brief, Controlled Watchlist & 100% Provenance)**:
  Unnumbered 7-block Markdown (hiding `block_3_today_events` cleanly when empty)
  must block Chinese and English attribution patterns, URLs, domains, footnote
  tags, secrets, and raw evidence IDs, allowing 6-digit stock codes strictly in
  Block 5's controlled watchlist slot. Private `v3/` SQLite (256 MiB / 65536
  pages, one-way read-only import from `v2/`, preserving existing V1/V2 external
  stores untouched) maintains `formal / shadow / replay / drill` table/dir
  isolation and immutable original `.md` + `.eval.json`. Zero-source M3
  `supersedes` addenda emit cleanly to separate run directories, skip reminder
  ACKs, and evaluate original vs corrected records separately.
- **Red Line 2 (Point-in-Time Replay, 4D Allowlist & Role 2 Small-Sample Guard)**:
  Market batches enforce `origin_kind` (`live_capture` / `historical_backfill` /
  `revision`) and reconstruct state strictly by `received_at <= as_of_utc`;
  event loads reconstruct sector/impact/direction/status/ACK strictly at uniform
  UTC cutoffs. `v3_outbound_policy.json` forbids empty license sets and defaults
  unknown licenses to deny; non-core single-source denials strip only that
  source (`strip_source_only`). `Role 2` receives only `formal` settled samples
  (`settled_at <= as_of_utc`) and **must never see percentages when bucket
  `N < 15`** (`insufficient_sample(n)` only), plus structured `KEEP / DOWNGRADE
  / DROP` event auditing. Tier A auto-confirm requires exact 4-tuples,
  non-empty `report_period` for cross-period merges, idempotent resolution keys,
  and realized evidence (`actual_event_date <= trade_date`); `0-LLM` shadow is
  default (`posts = 0`).
- **Red Line 3 (Honest Dual-Track Acceptance & V1/V2 Isolation)**: Never modify
  `market_intelligence/research.py` (`research.safe_text`), `store.py`,
  `v2_contracts.py`, `contracts/v2_*`, or break V1/V2 historical suites. Real
  network fetches and LLM calls stay gated behind `--allow-network` in non-CI.
  V3 engineering closeout requires **5 consecutive formal 3-LLM live sessions**
  (excluding degraded observe days) + **>= 1 controlled M3 drill** + dual-OS CI;
  V3 research validation requires **>= 20 live trading days** and **>= 30
  deduplicated matured `(trade_date, sector_code)` T+5 samples**.

### V3 Stage Milestones (`V3-S0` to `V3-S6`)

1. **V3-S0**: Update `AGENTS.md`, freeze `BLUEPRINT_V3.md`, `contracts/v3_extension.toml`, validator `market_intelligence/v3_contracts.py`, `tests/product/test_v3_contracts.py`, and `project-state/DELIVERY_STATUS.md`.
2. **V3-S1 (parallel with V3-S2)**: `v3_market_store.py` (256 MiB, point-in-time batches, read-only `v2 -> v3` import), `v3_calendar.py` (2026–2027 holiday calendar), `v3_market_collect.py` & `v3_history.py` (Tushare Pro primary + isolated AkShare / V2 public fallback, GET/POST strict TLS, OHLC/valuation/constituent/flow/macro backfill & retries).
3. **V3-S2 (parallel with V3-S1)**: `v3_event_store.py` (256 MiB point-in-time event reconstruction), `v3_sources.py` (GET/POST V1 4 primary sources + `bls_macro` + CNINFO code stripping, zero PDF scraping), `v3_event_resolution.py` (4-tuple/report-period dedup, idempotent Tier A auto-confirm, Role 0 Tier B triage fast-confirm queue, cluster compression, Block 6 severity gate).
4. **V3-S3**: `v3_evaluation.py` (full 31-sector denominator, excess-return FN truth & 4-bucket attribution, 0-LLM Shadow baseline comparator, `backfill_assisted_replay` isolation, companion file locking).
5. **V3-S4**: `v3_formulas.py` (activate `F14` + implement `F15–F23`) and `v3_watchlist.py` (`F24` deterministic Observe-Only leader filter), shadow-validated before promotion.
6. **V3-S5**: `v3_outbound.py`, `v3_budget.py`, `v3_review.py` (3-LLM orchestration + `N>=15` guard + `KEEP/DOWNGRADE/DROP`), `v3_brief.py` & `v3_brief_guard.py` (7-block editor + English guard + Block 5 controlled code slot), `v3_corrections.py` (zero-source M3 `supersedes`).
7. **V3-S6**: `v3_daily.py` (`run/backfill/confirm/correct/signoff/report/summary`) + full negative matrix + dual-OS CI + Track 1 (`V3_ENGINEERING_CLOSED`) and Track 2 (`V3_RESEARCH_VALIDATED`) live acceptance.

---

## Historical V1 / P4 Archive (Closed, Read-Only Reference — Grants No V2 Runtime Authority)

The v1 MVP scope (`BLUEPRINT.md`, milestones M1–M2 accepted and closed out in
PR #29 `2274cf8`; former M3 deferred into V2; VPS/Telegram permanently removed)
and all historical `P4*` packages preserved below are strictly read-only
historical evidence and grant no current V2 runtime permissions or locks.

### Historical P4FIRSTDATA Package (Closed)

P4FIRSTDATA executed its operator-authorized nine-request live capture at
`c71089a65f099ae9c8a2e54409f8e064727b77e8`. The sanitized receipt is
`docs/evidence/p4firstdata-observation.json`, the four-actor review ledger is
`docs/reviews/p4firstdata-ledger.json`, and the closed contract is
`contracts/p4firstdata_daily.toml`. The runtime allowance is closed. Alignment
with PR #24 (`1dc6ecb`) retired the per-package `tools/governance_contract.py`
script in favor of PR #24's lightweight CI workflow.
`market_intelligence/daily_live.py` fails closed against live re-dispatch.

### Historical P4LIVENEWS Six-Source Live Primary News Probe (Merged)

Start from human-merged PR #22 (`ae53521b9273d1bd74f8b17dd2730470b324820d`)
on `stage6-live-news-probe`. Read Blueprint v1 (`BLUEPRINT.md`),
`START_CONSTRUCTION_PROMPT.md`, the frozen `contracts/p4livenews_probe.toml`
and `docs/P4LIVENEWS_PROBE.md`. Before implementation, the independent
Entry/Prompt Auditor must record `PASS` in `docs/reviews/p4livenews-entry.json`
for the digest of the three frozen `planning` files.

The six free, no-key official sources are `fed_press`, `bls_macro`,
`hkex_news`, `nvidia_ir`, `sec_edgar` and `cninfo_disclosure`. Set
`per_source_max_attempts = 5`, including the initial probe, with a global cap
of 30 requests. Follow the pre-approved ordered strategy table in
`market_intelligence/multi_source_fetch.py`. Reserve each attempt before
dispatch in the durable journal at `store.external_path` outside Git. Never
reset it. The package-wide `repair_limit = 1` covers all in-scope code and
documentation repairs. Escalate any R2+ repair to a human before proceeding.

Before reserving each attempt, `observe` must verify the original PR #22 base
HEAD and named branch, the digest-bound entry `PASS`, and the staged snapshot
with full offline validation `PASS`, independent read-only Reviewer `PASS` and
separate Pre-Probe Release Checker `PREPROBE_READY`. Dispatch requires explicit
`--allow-network` and non-CI execution. Changed snapshots require fresh
validation, review and pre-probe release.

Keep raw payloads out of Git. API keys, secret access, model calls, Telegram,
scheduling, trading and VPS operations are prohibited. For every
`abandoned_after_5_attempts` source, disclose each attempt's `failure_reason`
and a clear, non-empty `abandoned_root_cause` explaining the repeated failures.
A-share three-index live coverage stays 0/3 and dated end-to-end live MVP runs
stay 0/3. After all six outcomes are recorded, require independent final Release
Checker `LOCAL_READY_FOR_PR`, exact-head Ubuntu and Windows offline CI, and human
merge.

### Historical P4MULTI Multi-Source Primary News Matrix (Merged)

Start from human-merged PR #21 (`134db7f`). Read `START_CONSTRUCTION_PROMPT.md`
and the frozen P4MULTI contract. Use authored RSS/JSON payloads and external
temporary SQLite stores. Live primary-news verification is 0/1 and dated
end-to-end live runs are 0/3. Any individual live news source is dropped after
at most 3 failed onboarding attempts (`per_source_max_attempts = 3`). Preserve
historical receipts, PR #21 code and quota ledgers. Real requests, credential
access, model calls, Telegram, scheduled runs, trading and VPS remain closed.
The validated snapshot requires independent review, separate release checking,
exact-head CI and human merge.

### Historical P4NEWS Primary News Daily Brief (Merged)

Preserve the P4NEWS contract, `primary_news_brief.py` implementation and
historical receipts. All prior source allowances remain closed.

### Historical P4IDX 369 Three-Index Daily Brief Evidence (Merged)

Preserve the P4IDX contract, three-index implementation and historical receipts.
All prior source allowances are closed.

### Historical P4KEY Source Candidate (Merged)

Read START_CONSTRUCTION_PROMPT.md and the named P4KEY contract. Zero-cost
registration/key eligibility does not open runtime. This package is offline:
no account access, key handling, live transport, real payload retention or
reuse of prior allowances. Preserve historical files and exact-head review,
release and CI evidence. Human merge only.

### Historical P4FED Package (Closed)

Preserve the P4FED contract, core profile and historical receipts. The only
former network action was a separately reviewed, fixed one-use Board RSS
check. No historical allowance can be re-used. Do not read secrets or
enable general collection, model, Telegram, scheduled runs, trading or VPS.

### Historical P4CORE Package (Merged)

The P4CORE contract is historical evidence. All prior
network gates remain closed. The core profile is offline and does not grant
any provider or runtime permission. Preserve all historical evidence.

### Historical P4MVP Package (Merged)

Use START_CONSTRUCTION_PROMPT.md and contracts/p4mvp_offline_readiness.toml.
Older entries are historical, not runtime authority. All source/network gates
remain closed. This package reuses the repository's automated scope, validation,
review receipts and protected CI, with native Codex subagents for disjoint
Builder slices and independent review/release. No new consumer rights.

### Historical P4T Construction Entry (Closed)

The former P4T package below is preserved for context only; its runtime gate is closed.
Read START_CONSTRUCTION_PROMPT.md, BLUEPRINT.md, project-state/state.json,
governance/policy.toml and contracts/p4t_tencent_daily_index.toml with its named
inputs only when auditing P4T history. It grants no current operation or allowance.

Only its nine mutable and 23 new paths may change against the content-bound
historical view. Independent entry/Prompt Auditor PASS precede implementation.
Independent read-only Reviewer and separate Release precede the one bounded
technical probe. Unknown upstream rights stay unknown; normal source-policy
operations stay blocked. The proposed probe exception is inactive until reviewed.
All general model, Telegram, scheduler, trading and VPS permissions stay false.
Current checks use tools/governance_p4t.py; old gates and receipts are historical,
not current approvals. Preserve old tests and failed results, no quota resets.
The one-cycle P4T repair bound is separate from the consumed P4D repair history.
Never treat the unpublished diagnostic checkpoints as human-merged dependencies.
Only named result receipts may be appended after snapshot approval. Stop on
unexpected changes, failed gates or unknown scope. Human merge is mandatory.

### Historical Explicit Operator Supplement (Closed)

The user reauthorized exactly one final connection diagnostic on2026-11-19.
For this operation only, read operations/p4d-final-connection/contract.json.
Its named entry, scope check and fresh independent approvals govern the new
one-use allowance. P4D and its old gates remain blocked, with no quota reset.
Only the supplement's named additions and two documentation paths may change.
No product code, old checker/test, state/policy, SDK or historical receipt changes.
This is a local operator checkpoint, not a PR-ready construction package.
Failure/UNKNOWN ends BaoStock candidate work; replacement research is documents
only, with no alternate-source probe. After this operation stop for the next
reviewed construction package. The rules below remain the historical P4D entry
and do not authorize reusing its consumed diagnostic or conditional Phase B.

Use only this public repository. Read START_CONSTRUCTION_PROMPT.md, BLUEPRINT.md,
active state/policy, contracts/p4d_protocol_recovery.toml and its required inputs.
Never access archived/private projects. Blueprint stays v1.

P4B PR13 is merged; its failed observation and consumed quota remain historical.
P4D is one medium two-checkpoint protocol-recovery package on
stage1-baostock-protocol-recovery. Fresh user authorization permits one login
diagnostic and, after supported repair and fresh independent review/release,
one two-index verification. The contract is the sole detailed scope/limit list.
All payloads remain bounded in RAM, only sanitized results persist. Never reset
or delete old journals. No handwritten SDK replacement, speculative retries,
paid/key source, model, Telegram, trading, scheduling, deploy or VPS.

Use one main integrator and bounded independent agents; no repeated reading or
duplicated prompts without a concrete need. Entry/Prompt Auditor PASS precede
implementation. Independent read-only Reviewer and separate Release Checker
remain mandatory at both network checkpoints. One total R0/R1 findings repair
cycle; another BLOCK, unknown or R2+ escalates. Builder cannot self-review;
CI is not Reviewer PASS. Freeze decision inputs before review, record actual
attestations afterward. Old or phase-A approvals never approve changed code.

Use apply_patch, named staging, verified noreply identity and no codex/ prefix.
Python3.12 and existing isolated locked SDK only. Keep prior product/governance
protections and immutable history. Stop on unexpected dirt, secrets, scope or
failed gates. No merge, bypass, force push or inherited shutdown authorization.
After actual terminal results, final Release and exact-head CI, stop at human
merge. Report prior/current/remaining work plus local counts, freshness,
duplicate outcomes and gaps; never equate tests with live MVP acceptance.
