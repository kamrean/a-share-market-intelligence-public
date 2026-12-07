# Project Work Rules (V2 Charter)

## Active Blueprint, Dynamic State & Contracts

Before planning or proposing any work package, always read
`project-state/DELIVERY_STATUS.md` for dynamic stage status, active blockers,
real run evidence, P2 backlog, and closed routes. Do not duplicate dynamic
stage state here.

- **Active Blueprint**: `BLUEPRINT_V2.md` (`BLUEPRINT.md` is frozen v1 historical
  reference only, closed out in PR #29 at `2274cf8`).
- **Frozen V2 Stage 0 Contracts**: `contracts/v2_sector_taxonomy.toml`,
  `contracts/v2_global_contract.toml`, and `market_intelligence/v2_contracts.py`.
- **V2 North Star & Final Target**: Deliver a local, read-only, single-command
  post-close Chinese A-share research pipeline that emits a zero-source-noise
  minimal 5-block daily brief (`block_1_market`, `block_2_today_events` [omitted
  when no severe event occurs], `block_3_sectors`, `block_4_top3_signals`,
  `block_5_upcoming_events`) grounded in verified daily/sector volume-price
  data, dual-timeline event & 3-day cooldown reminder tracking, 14 deterministic
  financial formulas, and lightweight 3-role Multi-Agent review (`2 isolated
  LLMs + 1 deterministic editor/guard`).

## Official Core Product Feature (`personal_graded_signals_allowed = true`)

- **Graded Self-Use Trading Signals (`L1`–`L5`)**: Personal graded sector
  buy/sell/observe direction signals (`L1 Strong Buy Reference`, `L2 Buy
  Reference`, `L3 Observe [default/failsafe]`, `L4 Sell / Avoid Reference`,
  `L5 Strong Sell / Strict Avoid Reference`) are an official project feature.
- **Dual-Evidence & Observation Failsafe**: Directional signals (`L1`/`L2` or
  `L4`/`L5`) require deterministic formula + verified event **dual-evidence
  alignment**. Multiple transformations of the same price-volume input count as
  only one algorithmic dimension; future scheduled reminders never count as
  realized evidence. Single-dimension strength (e.g., power sector top-1 gain
  without both formula and event support) is hard-locked to `L3 Observe`.
- **Direction & Scope Discipline**: Pre-LLM deterministic logic computes
  `max_allowed_level`; post-LLM adjudication enforces the fixed 5-step rule.
  Downgrades move strictly toward `L3` and never flip buy/sell direction.
  `L4`/`L5` explicitly represent reduce/exit reference for holders and strict
  no-bottom-fishing avoidance for non-holders (never short-selling instructions).
  Sector-level signals must never auto-map to individual constituent stocks.

## Permanent Non-Goals & Governance Model

- **Permanent Non-Goals**: Never build brokerage integration, automated order
  placement/execution, automated position sizing or portfolio control, public/paid
  advisory services, unattended **VPS deployment**, **Telegram delivery**, or
  foreign **KOSPI / SP500** benchmark tracking.
- **Minimal Governance & Lightweight Orchestration**: Never build heavy generic
  governance management systems, custom state machines, or heavy multi-agent
  frameworks. Govern V2 using contract scope lock + fixed-order Python pipeline
  + independent review + offline dual-OS CI (`ubuntu-24.04`, `windows-2022`) +
  human merge (`main` remains protected; never auto-merge or force-push).

## V2 Operating Red Lines

- **Red Line 1 (Zero-Source Brief + 100% Private Provenance + Active Pruning / Cold Archive)**:
  Human-facing 5-block Markdown (unnumbered section headings, zero skipped
  numbers when `block_2` is hidden) must hide all source names, domains, raw
  URLs, footnote tags, and internal evidence IDs via context-aware attribution
  guarding (blocking source attribution without false-blocking normal financial
  subjects such as Fed or HKEX policy events). Private SQLite and local JSON
  ledgers share the same `run_id` and preserve 100% full provenance, intermediate
  formula values, and two-role adjudication records. Events exceeding 5 trading
  days past `event_date` without confirmation transition to
  `expired_unverified`; expired low-impact events are pruned from active pending
  and brief pools while historical decision evidence stays indexed in the cold
  archive.
- **Red Line 2 (Four-Dimensional Outbound Allowlist & Secrets Discipline)**:
  Every field sent to external models must pass `source_license ×
  field_allowlist × purpose × recipient` (derived indicators trace all upstream
  input licenses). Intersect required role fields with the 4D allowlist before
  calling any LLM and fall back cleanly to local `L3 Observe` on missing
  permission. Never commit API keys, restricted market datasets, raw provider
  price levels, or host machine paths to Git or logs.
- **Red Line 3 (Honest Dual-Track Acceptance & V1 MVP Isolation)**: Never treat
  offline unit tests, synthetic fixtures, or historical replays as live business
  acceptance. Never modify legacy `research.safe_text` or break V1 MVP tests
  and strict byte-for-byte legacy brief verification (`_root_record`,
  `tests/product/test_p3.py`, `tests/product/test_gemini_brief.py`). Real
  network fetches and live LLM calls remain gated behind explicit non-CI
  authorization (`--allow-network`).

### V2 Stage Milestones (`V2-S0` to `V2-S6`)

1. **V2-S0**: Rewrite `AGENTS.md`, freeze `BLUEPRINT_V2.md`, `contracts/v2_sector_taxonomy.toml`, `contracts/v2_global_contract.toml`, and validator `market_intelligence/v2_contracts.py` (decoupling S1 and S2).
2. **V2-S1**: Complete daily market turnover/volume + unified-taxonomy sector gains & turnover (up to 2 candidate online adapters plus unified-contract local daily table fallback).
3. **V2-S2**: Onboard 2–3 high-timeliness news sources + dual-timeline event ledger (`raw_time_span`, `published_at`, `received_at`, `event_date`) + 3-calendar-day broadcast cooldown reminders + active pruning & cold archive.
4. **V2-S3**: Implement 14 deterministic financial formulas with short/long-window decoupling and pre-LLM `max_allowed_level` dual-evidence gating.
5. **V2-S4**: Implement 4D outbound intersection + 2 isolated LLM roles (Analyst & Risk/Devil's-Advocate) + post-LLM deterministic adjudicator + isolated V2 free-text guard + upfront risk budget reservation.
6. **V2-S5**: Implement Role 3 deterministic minimal 5-block template + context-aware zero-source outbound guard + single-transaction dual write (`run_id`) & reminder ack writeback.
7. **V2-S6**: Complete end-to-end offline negative matrix, frozen-threshold consecutive post-close A-share live runs, T+1/T+3/T+5 forward tracking, and user sign-off V2 closeout.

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
