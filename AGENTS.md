# Project Work Rules

## Permanent Project North Star, Boundaries & Milestones

Before planning or proposing any work package, always read
`project-state/DELIVERY_STATUS.md` for the current stage goal, active blockers,
deferred items, real run evidence, and abandoned routes. Do not duplicate
dynamic stage state here.

- **MVP Target (North Star)**: Run the complete local research pipeline
  end-to-end over verified market daily bars and primary news with a real LLM,
  producing a concise, accurate, template-compliant Chinese A-share research
  daily brief with grounded analytical review. Once minor MVP polish items are
  closed, advance to the post-MVP blueprint upgrade covering overall review
  logic, data depth, and output redesign.
- **Permanent Non-Goals**: Never build brokerage integration, order placement,
  position sizing, portfolio control, executable trade signals, or automated
  trading. Unattended **VPS deployment** and **Telegram phone delivery** are
  permanently removed from this project's target and blueprint (user decision,
  `2026-12-07`). Do not build extra governance management systems, custom
  state machines, or heavy automation frameworks beyond lightweight Markdown
  records and existing tests.
- **Red Line 1 (Evidence Integrity)**: Every verifiable substantive factual
  claim must bind to valid, legal, traceable evidence IDs in the structured
  private artifacts (while human-facing rendered Markdown briefs follow the
  user's clean display template without raw inline ID clutter once cleaned up).
  Referencing still-valid historical evidence across days is permitted. Clearly
  distinguish facts, analysis, and hypotheses; never present unproven causality
  as fact. Data without official comparison (such as `NOT_COMPARED`) is not
  treated as erroneous by default, but its status must remain honest in
  structured receipts. Never fabricate, zero-fill, or present synthetic
  fixtures as live observations.
- **Red Line 2 (Authorization & Safety)**: Never bypass data-use rights,
  read-only non-trading boundaries, or security controls. Keep API keys,
  restricted raw source payloads, and raw provider price levels strictly in
  local environment variables and private stores outside Git; never commit them
  to Git, logs, or public receipts, or send unauthorized payloads to external
  models.
- **Red Line 3 (Honest Acceptance & Dual-Track Progress)**: Never mark offline
  tests, synthetic fixtures, or controlled drills as live-run completion. Track
  engineering progress (PRs/tests) separately from the real business milestones
  below; every merged PR must state which real milestone it advanced (or why it
  was still necessary if none advanced).

### Real Business Milestone Definitions

1. **M1**: Obtain lawful, verifiable real A-share core data (benchmarks and
   primary news), explicitly distinguishing interface connectivity,
   `LIVE_FETCHED`, accuracy verification (`LIVE_VERIFIED`), and user acceptance.
2. **M2 (Core MVP Acceptance)**: Run the complete local real-data + real-model
   pipeline and produce a locally rendered, accurate, template-compliant A-share
   research daily brief grounded in daily market data and primary news, passing
   human verification with recorded evaluation samples.
3. **M3 (Deferred to Post-MVP Upgrade)**: Systematic error handling and linked
   corrections (`supersedes`) on real briefs; explicitly deferred by user
   decision (`2026-12-07`) until the post-MVP blueprint upgrade.
4. **Post-MVP Blueprint Upgrade**: After closing minor MVP formatting and
   correctness polish items, redesign the overall review/verification logic,
   data coverage, and report output architecture.

## Historical P4FIRSTDATA Package (Closed)

P4FIRSTDATA executed its operator-authorized nine-request live capture at
`c71089a65f099ae9c8a2e54409f8e064727b77e8`. The sanitized receipt is
`docs/evidence/p4firstdata-observation.json`, the four-actor review ledger is
`docs/reviews/p4firstdata-ledger.json`, and the closed contract is
`contracts/p4firstdata_daily.toml`. The runtime allowance is closed. Alignment
with PR #24 (`1dc6ecb`) retired the per-package `tools/governance_contract.py`
script in favor of PR #24's lightweight CI workflow.
`market_intelligence/daily_live.py` fails closed against live re-dispatch.

## Historical P4LIVENEWS Six-Source Live Primary News Probe (Merged)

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

## Historical P4MULTI Multi-Source Primary News Matrix (Merged)

Start from human-merged PR #21 (`134db7f`). Read `START_CONSTRUCTION_PROMPT.md`
and the frozen P4MULTI contract. Use authored RSS/JSON payloads and external
temporary SQLite stores. Live primary-news verification is 0/1 and dated
end-to-end live runs are 0/3. Any individual live news source is dropped after
at most 3 failed onboarding attempts (`per_source_max_attempts = 3`). Preserve
historical receipts, PR #21 code and quota ledgers. Real requests, credential
access, model calls, Telegram, scheduled runs, trading and VPS remain closed.
The validated snapshot requires independent review, separate release checking,
exact-head CI and human merge.

## Historical P4NEWS Primary News Daily Brief (Merged)

Preserve the P4NEWS contract, `primary_news_brief.py` implementation and
historical receipts. All prior source allowances remain closed.

## Historical P4IDX 369 Three-Index Daily Brief Evidence (Merged)

Preserve the P4IDX contract, three-index implementation and historical receipts.
All prior source allowances are closed.

## Historical P4KEY Source Candidate (Merged)

Read START_CONSTRUCTION_PROMPT.md and the named P4KEY contract. Zero-cost
registration/key eligibility does not open runtime. This package is offline:
no account access, key handling, live transport, real payload retention or
reuse of prior allowances. Preserve historical files and exact-head review,
release and CI evidence. Human merge only.

## Historical P4FED Package (Closed)

Preserve the P4FED contract, core profile and historical receipts. The only
former network action was a separately reviewed, fixed one-use Board RSS
check. No historical allowance can be re-used. Do not read secrets or
enable general collection, model, Telegram, scheduled runs, trading or VPS.

## Historical P4CORE Package (Merged)

The P4CORE contract is historical evidence. All prior
network gates remain closed. The core profile is offline and does not grant
any provider or runtime permission. Preserve all historical evidence.

## Historical P4MVP Package (Merged)

Use START_CONSTRUCTION_PROMPT.md and contracts/p4mvp_offline_readiness.toml.
Older entries are historical, not runtime authority. All source/network gates
remain closed. This package reuses the repository's automated scope, validation,
review receipts and protected CI, with native Codex subagents for disjoint
Builder slices and independent review/release. No new consumer rights.

## Historical P4T Construction Entry (Closed)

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

## Historical Explicit Operator Supplement (Closed)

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
