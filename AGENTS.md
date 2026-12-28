# Project Work Rules (V4 Charter)

## Active Blueprint, Dynamic State & Contracts

Before planning or proposing any work package, always read
`project-state/DELIVERY_STATUS.md` for dynamic stage status, active blockers,
real run evidence, P2 backlog, and closed routes. Do not duplicate dynamic
stage state here.

- **Active Blueprint**: `BLUEPRINT_V4.md` (Codex Lead Final — Frozen at Stage 0).
  Historical baselines are strictly read-only archives:
  `BLUEPRINT_V3.md` (`FROZEN_AT_V3_1` at PR #47 `9036f76`; original V3 5-day
  formal live window recorded as `SKIPPED_BY_USER`),
  `BLUEPRINT_V2.md` (closed out and `USER_ACCEPTED` at PR #39 `be968e3`), and
  `BLUEPRINT.md` (v1 MVP closed out and `USER_ACCEPTED` at PR #29 `2274cf8`).
- **Frozen Stage 0 Contracts**: `contracts/v4_contract.toml`,
  `market_intelligence/v4_contracts.py`, plus preserved upstream baselines
  `contracts/v2_sector_taxonomy.toml`, `contracts/v2_global_contract.toml`,
  `market_intelligence/v2_contracts.py`, `contracts/v3_extension.toml`, and
  `market_intelligence/v3_contracts.py`.
- **V4 North Star & Four Soul Principles**: Shift from component building to
  **proving real daily user usefulness** — building a personal, local,
  read-only A-share post-market intelligence product that consistently beats
  the strongest available **`ChatGPT Scheduled Tasks`** setup in paired blind
  evaluations. Every module must serve at least one of four soul principles:
  1. **Delta (信息增量)**: What is known today that was not known yesterday?
  2. **Expectation & Hypothesis Gap (预期差与假设偏差)**: Where did actual
     facts diverge from verified expectations or frozen hypotheses?
  3. **Falsification & Correction (证伪与纠偏)**: What evidence invalidates
     prior judgments, and why were they wrong?
  4. **Verifiable Scenarios (可验证推演)**: What observable event next confirms
     or invalidates today's judgment?

## Two-Layer Decoupled Architecture & V4 Capabilities

- **Mandatory Two-Layer Decoupling (Effective from V4-S0)**:
  - **Layer 1 — Intelligence Core (`intelligence_core`)**: Complete standalone
    product owning `ResearchSnapshot`, 8-type Delta detection, 7-field
    lightweight `ResearchClaim`, 31-sector multi-horizon rotation & 4-state
    hysteresis (`relative_weak` / `relative_improving` / `sustained_strong` /
    `strength_weakening`), anomaly divergence radar, 6D event model
    (`C / T / A / N / P / B`, strict time-bucket isolation `T+1 / 3D / 7D` and
    `>7D` long-term calendar, intra-bucket `3A + 3N + 2P + B`), 7-field industry
    impact cards with four isolated expectation benchmarks and `A/B/C/D/UNKNOWN`
    company business evidence sufficiency, automated 4-state historical judgment
    verification ledger, personal watchlist (`semiconductor`, `robotics`,
    `power_energy` + `<= 10` tracked events), and three-layer same-snapshot
    reading delivery. **Layer 1 must have zero dependency on Layer 2.**
  - **Layer 2 — Personal Directional Extension (`personal_directional_extension`)**:
    Disabled by default (`extension_default_enabled = false`); retains optional
    personal-only sector graded signals (`personal_graded_signals_allowed = true`,
    `L1–L5` with dual-evidence alignment and strict downgrade toward `L3`) and
    deterministic Observe-Only constituent leader watchlist
    (`constituent_watchlist_observe_only_allowed = true`, `<= 3` per sector,
    no stock ratings/targets/sizing). **One-way read-only consumption only**:
    holdings, risk preferences, and ratings must never reverse-pollute Layer 1
    facts, evidence weights, counterevidence, event admission, or evaluations.
    First-round product blind testing evaluates Layer 1 only.
- **Three-Layer Same-Snapshot Reading & `v4_brief_guard` (Replacing Absolute Zero-Source)**:
  - Quick Summary (`<= 60s`, `200–300` chars; zero URLs/IDs/source clutter),
    Standard Brief (`3–5 min`, `1,200–2,000` chars; 7 on-demand modules, raw
    index/ranking tables removed, concise evidence markers allowed), and
    Verification Appendix (on-demand lawful sources, timestamps, calculation
    methodology, coverage, and counterarguments) must all render from one frozen
    snapshot — never three separate LLM generations.
  - `v4_brief_guard` enforces five mandatory defenses (no fabricated citations,
    no citation mismatch, strict `pre_close`/`post_close` time-window guard,
    4-purpose permission intersection across local storage / personal display /
    model outbound / external redistribution, and sensitive-leak guard with
    controlled entity slots preventing misblocking of companies like `东方财富`
    and `同花顺`).
- **Dynamic 0/1/2-Call DeepSeek Orchestration & Three-Tier Tooling**:
  - Single-provider DeepSeek primary; dynamic `0 / 1 / 2` LLM calls (`max_posts_per_run = 2`,
    failed requests count toward posts; forced independent adversary review
    `KEEP / DOWNGRADE / DROP` on high-risk conditions; `shadow` defaults to `0`
    LLM posts).
  - Tooling discipline: `L0` structured APIs/RSS/HTML (`~80%`, Tushare Pro
    primary + isolated AkShare / public fallback + paginated CNINFO metadata),
    `L1` Playwright for select dynamic public pages (`~15%`), `L2`
    `agent-browser` / Computer Use strictly for discovery & troubleshooting
    (`~5%`, forbidden in daily automated pipelines, forbidden as sole financial
    evidence, never touching credentials/login walls/CAPTCHA).

## Permanent Non-Goals, Legal Boundaries & V1/V2/V3 Isolation

- **Personal Local Self-Use Only**: Public or paid securities investment
  advisory services are forbidden without independent legal, regulatory
  (Securities Law Art. 160 / CSRC stock-picking software rules), and data
  redistribution licensing approval. Disclaimers or disabling Layer 2 do not
  grant commercial licensing.
- **Permanent Non-Goals**: Brokerage integration, automated order execution,
  position sizing/portfolio control, stock-level `L1–L5` ratings/price targets,
  unattended **VPS deployment**, **Telegram delivery**, **KOSPI / SP500**,
  **`sec_edgar`**, Chinese announcement **PDF full-text scraping**, bypassing
  CAPTCHAs/login walls, secrets in Git/DB/prompts/logs/browser contexts,
  heavy governance state machines, microservices, message queues, vector/graph
  DBs at start, multi-round LLM debate, and pre-market/intraday monitoring in V4
  (deferred to V5).
- **Controlled Code Unfreezing & Read-Only External Archives**:
  - External historical stores (`v1` files, `v2/`, `v3/`) remain permanently
    read-only and untouched; all V4 data writes exclusively under isolated `v4/`.
  - Approved V4 packages may refactor/decouple shared logic from V1/V2/V3 while
    preserving `market_intelligence/research.py` (`research.safe_text`),
    historical contract originals, receipts, and regression suites.

## V4 Conditional Wave Roadmap & Governance Discipline

1. **V4-S0**: Freeze `BLUEPRINT_V4.md`, update `AGENTS.md`, `README.md`,
   `project-state/DELIVERY_STATUS.md`, add `contracts/v4_contract.toml` +
   `market_intelligence/v4_contracts.py` + `tests/product/test_v4_contracts.py`,
   and execute non-CI read-only Tushare/CNINFO/SQLite capacity probes.
2. **Wave 0 (`~7` person-days, zero new crawlers)**: Minimal verifiable core
   (`ResearchSnapshot` + 8-type Delta, judgment verification ledger + M3 chain,
   31-sector rotation + 4-state hysteresis + 3 anomaly divergences, three-layer
   same-snapshot renderer + 5-defense guard, 6D events + 7D radar + initial 3
   themes `semiconductor`/`robotics`/`power_energy`, and blind benchmark kit).
3. **Mandatory Two-Stage Stop-Loss Blind Test vs `ChatGPT Scheduled Tasks`**:
   - **Stage 1 (8 trading days)**: Win `>= 5` days, `>= 3` distinct days with
     unique verifiable delta, and `0` major fact errors to continue; `<= 3` wins
     triggers hard stop on further engineering expansion.
   - **Stage 2 (20 cumulative trading days)**: Relative utility lift `>= 15%`
     under frozen 6D weights (`25/20/15/15/15/10`), quick summary `<= 60s`,
     standard brief `<= 5 min`, repeat rate `<= 10%`, independent reference
     recall `>= 85%`, traceability `100%`, invalidation coverage `100%`, `0`
     major fact errors, `20/20` valid pairs.
4. **Wave 1 & Wave 2 (Strictly Conditional)**: Expand full-A half-year equity
   shards, domestic ministry policies, paginated CNINFO, dual-layer financials,
   4-quadrant virtual tracking (`>= 30` samples / `>= 10` companies / OOS), and
   cross-week weekend reports (never concatenating 5 dailies) **only** based on
   real blind-test failures and missed-event evidence.
5. **Dual-Model Review & Merge Gate**: Antigravity builds and verifies locally;
   Codex conducts independent read-only review pinned to **`gpt-6.3-astra`**
   with `reasoning_effort = "ultra"`, `service_tier = "default"`, and
   `-s read-only --ephemeral` (never Fast/Ultrafast or silent downgrades);
   dual-OS offline CI (`ubuntu-24.04`, `windows-2022`) must pass on exact head;
   human merge is mandatory.

---

## Historical V3 Archive (`FROZEN_AT_V3_1`, Read-Only Reference)

V3 engineering (`V3-S0`..`V3-S6` and `V3.1`) was frozen at PR #47 (`9036f76`,
dual-OS CI Run `52115204064` green). Its original 5-day consecutive live formal
window was terminated and recorded as `SKIPPED_BY_USER` on `2026-12-28` so work
could pivot directly to V4. `BLUEPRINT_V3.md` and `contracts/v3_extension.toml`
remain frozen historical references and grant no new V4 runtime scope.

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
