# Project Work Rules

## P4FIRSTDATA First Daily Live Data

Start from human-merged PR #23 (`7413f1b988f1ec3648d1dc792f3d51f4279683e4`)
on `stage7-first-daily-live`. Read Blueprint v1, `START_CONSTRUCTION_PROMPT.md`
and the schema v1 Tier-D contract `contracts/p4firstdata_daily.toml`. Freeze
`AGENTS.md`, `START_CONSTRUCTION_PROMPT.md` and the contract. Planning requires
zero network requests and zero secret reads. Before implementation, the independent Entry/Prompt Auditor
must append `PASS` to `docs/reviews/p4firstdata-ledger.json`, binding the
three-file planning digest and the contract SHA-256.

Use `market_intelligence/daily_live.py` for the pipeline and the shared
`tools/governance_contract.py` for governance. Limit changes to the contract's
five `mutable` paths and eight `additions`. Preserve every other PR #23 file
byte-for-byte, including the existing fetcher, stores, evaluators, historical
governance scripts, tests, contracts and receipts. In
`.github/workflows/governance.yml` switch only the three offline `check`,
`snapshot` and `gate` commands from `governance_p4livenews.py` to
`governance_contract.py` with `--contract contracts/p4firstdata_daily.toml --ci`.

For operation `p4firstdata-daily-20261205-v1`, apply these request budgets.

| Work | Maximum | Required handling |
| --- | --- | --- |
| 369 archive | 3 requests | Fetch `000001.SH`, `399001.SZ` and `399006.SZ` from `api.369.top`, both sessions (`2026-12-03`, `2026-12-04`) per symbol. Only the approved index transport may read `DATA369_API_KEY` in memory and send `X-API-Key` to that host. Persist via `IndexBarStore` and evaluate via `evaluate_369_market`. |
| Verified core news | 3 requests | Fetch real items from `cninfo_disclosure` (`www.cninfo.com.cn`), `fed_press` (`www.federalreserve.gov`) and `hkex_news` (`www.hkex.com.hk`). Persist normalized `SourcedNewsItem` records via `MultiSourceNewsStore` and evaluate via `evaluate_multi_source_news`. |
| Non-blocking final retries | 3 requests, 1 per source | Fetch `nvidia_ir` from `nvidianews.nvidia.com`. Accept official item URLs under `https://nvidianews.nvidia.com/`, `https://investor.nvidia.com/` and `https://blogs.nvidia.com/`. Use a clean, non-noreply SEC `User-Agent` for `sec_edgar` (`data.sec.gov`). Use free keyless BLS Public API v1 JSON for `bls_macro` (`api.bls.gov`). Record each repeat failure as `permanently_abandoned` with a clear, non-empty `abandoned_root_cause`. |

Restrict dispatch to the seven named fetch hosts. Refuse private DNS addresses
and redirects. Cap fetched and decompressed data at 2,097,152 bytes, transport
at 15 seconds and freshness at 2,678,400 seconds. Use a durable, operation-bound
journal resolved via `store.external_path` outside every Git checkout. Reserve
each request on disk before dispatch, up to nine total. Failures, timeouts,
interruptions and unknown outcomes consume reservations. Preserve them across
repairs and restarts. Leave PR #23's journal untouched.

Before each reservation, verify the original base HEAD and branch, both entry
digest bindings and the staged protected snapshot. Require full offline
validation `PASS`, independent read-only Reviewer `PASS` and separate read-only
Pre-Probe Release Checker `PREPROBE_READY` for that snapshot. Missing, `BLOCK`
or digest-mismatched entry, review or pre-probe receipts stop the operation.
Require explicit `--allow-network`. Refuse `--ci` or a set `CI`,
`GITHUB_ACTIONS` or `SSLKEYLOGFILE`. Refuse custom callbacks, clocks or journals
in live mode. A changed snapshot requires fresh validation, review and
pre-probe release. The single package-wide repair cycle (`repair_limit = 1`)
covers code and documentation together. Dispatch grants no code edits. Stop
for explicit human escalation before a second cycle or any R2+ code repair.

Render the deterministic three-part daily brief locally without a model in a
private location resolved through `store.external_path` outside Git checkouts.
Never log, return or persist the key, including in exceptions, Git, receipts,
SQLite or briefs. Publish only sanitized results in
`docs/evidence/p4firstdata-observation.json`. Exclude raw payloads, index
levels, changes and returns, article titles, URLs, cookies and local paths from
Git evidence. Use `docs/reviews/p4firstdata-ledger.json` as the single
append-only ledger with four distinct valid UUIDs for entry, review, pre-probe
release and final release.

Only verified news sources advance live primary news coverage. BLS success
counts solely as `macro_data` and never as news `live_verified`. The 369
archive supplies provider archive cells with `official_comparison = NOT_COMPARED`
unless separately compared. Dated end-to-end live MVP runs stay `0/3`.
Defer Gemini product research, review and editing to the next package and
private Telegram delivery to the final step. An operator-local interactive
model trial draft outside this package cannot count as product model acceptance.
Paid services, product model API calls, Telegram delivery, scheduled collection,
trading, broker operations, VPS operations and automatic merge are prohibited.

Run `test_daily_live.py` and `test_governance_contract.py` with stubbed
transport, the full offline product suite and all historical modern governance
suites. Exercise receipt and dispatch refusals, missing and leaked keys using
synthetic values, private DNS, redirects, oversize responses, gzip bombs, a
second final retry per source and custom live callbacks, clocks or journals.
Run `pip check`, `mvp demo --json`, `mvp_core preflight` and `git diff --check`.
After the terminal `COMPLETED` observation, obtain independent read-only Final
Release Checker `LOCAL_READY_FOR_PR` under the fourth UUID and offline
`governance_contract.py gate --contract contracts/p4firstdata_daily.toml --ci`
`PASS`. Require exact-head Ubuntu and Windows offline CI, including the three
governance commands and offline suites, before human merge. CI never reads the
key or makes live requests. Roll back by reviewed revert on the protected
human-merge path. Never delete, move or reset the journal to replenish budgets.

## Historical P4LIVENEWS (Merged)
## P4LIVENEWS Six-Source Live Primary News Probe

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
