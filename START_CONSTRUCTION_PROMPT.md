# P4FIRSTDATA First Daily Live Data

Start at human-merged PR #23 (`7413f1b988f1ec3648d1dc792f3d51f4279683e4`)
on `stage7-first-daily-live`. Read Blueprint v1 and the schema v1 Tier-D
contract `contracts/p4firstdata_daily.toml`. Freeze `AGENTS.md`, this prompt
and the contract offline with zero secret reads. Before implementation, have
the independent Entry/Prompt Auditor append `PASS` to
`docs/reviews/p4firstdata-ledger.json`, binding the frozen three-file planning
digest and the contract SHA-256.

Use the contract's five `mutable` paths and eight `additions` as the complete
change list. Keep all other PR #23 files byte-for-byte intact, including
`multi_source_fetch.py`, `multi_source_news.py`, `data369_daily.py`,
`index_brief_369.py`, `primary_news_brief.py` and all historical governance
scripts, tests, contracts and receipts. Use `tools/governance_contract.py` as
the shared governance entrypoint. In `.github/workflows/governance.yml`, switch
only the three `governance_p4livenews.py` invocations to `governance_contract.py`,
running `check`, `snapshot` and `gate` each with
`--contract contracts/p4firstdata_daily.toml --ci`.

Build `market_intelligence/daily_live.py` for `p4firstdata-daily-20261205-v1`.

1. Fetch the `2026-12-03` and `2026-12-04` archive bars in one request per
   symbol for `000001.SH`, `399001.SZ` and `399006.SZ` from `api.369.top`.
   Only authorized live index transport may read `DATA369_API_KEY` in memory
   and send it as `X-API-Key` to that host. Never log, return or store the key
   in Git, SQLite, briefs, exceptions or receipts. Persist bars via
   `IndexBarStore` and evaluate with `evaluate_369_market`.
2. Fetch real items from `cninfo_disclosure` (`www.cninfo.com.cn`), `fed_press`
   (`www.federalreserve.gov`) and `hkex_news` (`www.hkex.com.hk`). Write
   normalized `SourcedNewsItem` records via `MultiSourceNewsStore` and evaluate
   with `evaluate_multi_source_news`.
3. Run a non-blocking final retry for each previously abandoned source. Fetch
   `nvidia_ir` from `nvidianews.nvidia.com` and validate official item URLs
   against `https://nvidianews.nvidia.com/`, `https://investor.nvidia.com/`
   and `https://blogs.nvidia.com/`. For `sec_edgar` (`data.sec.gov`), use a
   clean, non-noreply SEC `User-Agent`. For `bls_macro` (`api.bls.gov`), use
   free keyless BLS Public API v1 JSON. Classify success only as `macro_data`.
   Mark each source that fails again `permanently_abandoned` with a clear,
   non-empty `abandoned_root_cause`.
4. Render a deterministic three-part daily brief without a model at a private
   local path resolved via `store.external_path` outside Git checkouts. Emit
   sanitized results only in `docs/evidence/p4firstdata-observation.json`.
   Exclude secrets, raw bodies, index levels, changes and returns, headlines,
   article URLs, cookies and local filesystem paths from Git evidence.

Before reserving **each request**, verify the original base HEAD and exact
branch above, the independent entry `PASS` and both digests. Check the staged
protected snapshot for full offline validation `PASS`, independent read-only
Reviewer `PASS` and separate read-only Pre-Probe Release Checker
`PREPROBE_READY`. Refuse a missing, `BLOCK` or digest-mismatched entry, review
or pre-probe receipt before spending any attempt. Require explicit
`--allow-network` and refuse `--ci` or a set `CI`, `GITHUB_ACTIONS` or
`SSLKEYLOGFILE`. Refuse custom callbacks, clocks and journals in live mode.
Revalidate, independently review and obtain separate pre-probe release after
any protected snapshot change.

Reserve on disk before dispatch in the durable journal for this operation.
Resolve it via `store.external_path` outside every Git checkout. Allow at most
3 index, 3 core news and 3 final retry requests, at most 1 per final retry
source and 9 total. Failed, timed-out, interrupted and unknown attempts consume
their reservations. Preserve the journal across repairs and restarts and keep
PR #23's journal untouched. Restrict requests to the seven `allowed_hosts`.
Reject private DNS addresses and redirects. Cap each fetch and its decompressed
output at 2,097,152 bytes, transport at 15 seconds and freshness at 2,678,400
seconds.

Run both focused suites (`test_daily_live.py` and `test_governance_contract.py`)
with stubbed transport, the full offline product suite and all historical modern
governance suites. Exercise every receipt, CI and opt-in refusal above, missing
and leaked keys with synthetic values, private DNS, redirects, oversize and
gzip-bomb responses, second attempts for final retry sources, and live-mode
custom callbacks, clocks and journals. Run `pip check`, `mvp demo --json`,
`mvp_core preflight` and `git diff --check`. One repair cycle (`repair_limit = 1`)
covers all package code and documentation. Dispatch grants no code edits.
Escalate to a human before a second cycle or any R2+ code repair. After an
authorized repair, repeat offline validation, review and pre-probe release
before further dispatch, using the same journal.

Count only verified news sources toward live primary news coverage. BLS v1
can never count as news `live_verified`. Record 369 provider archive cells with
`official_comparison = NOT_COMPARED` unless separately compared. Dated
end-to-end live MVP runs stay `0/3` while product model research, review and
editing and private Telegram delivery are disabled. Defer the Gemini adapter
to the next package and Telegram to the final step. An operator-local
interactive model trial draft outside the package cannot count as product
model acceptance. Prohibit paid services, product model API calls, Telegram
delivery, scheduled collection, trading, broker and VPS operations.

After recording the terminal `COMPLETED` sanitized observation, require an
independent read-only Final Release Checker to append `LOCAL_READY_FOR_PR`
to the single append-only `docs/reviews/p4firstdata-ledger.json`. Use four
distinct valid UUIDs for entry, reviewer, pre-probe release and final release.
Require offline `governance_contract.py gate --contract contracts/p4firstdata_daily.toml --ci`
`PASS` and exact-head Ubuntu and Windows offline CI before human merge. CI runs
the three offline governance commands and offline suites with zero key reads
and zero live requests. Automatic merge is prohibited. Roll back by reviewed
revert on the protected human-merge path. Never delete, move or reset the
journal to replenish budgets.

## Historical P4LIVENEWS entry (merged)
# P4LIVENEWS Six-Source Live Primary News Probe

Start at human-merged PR #22 (`ae53521b9273d1bd74f8b17dd2730470b324820d`) on
`stage6-live-news-probe`. Read Blueprint v1 (`BLUEPRINT.md`), the frozen
`contracts/p4livenews_probe.toml` and `docs/P4LIVENEWS_PROBE.md`. Freeze the
three files listed in `planning`. Implementation starts only after the
independent Entry/Prompt Auditor records `PASS` in
`docs/reviews/p4livenews-entry.json` against their digest.

Probe only the six free, no-key official sources `fed_press`, `bls_macro`,
`hkex_news`, `nvidia_ir`, `sec_edgar` and `cninfo_disclosure`. The hard
`per_source_max_attempts = 5` includes the initial probe, with at most 30
requests across all sources. Use the pre-approved ordered strategy table in
`market_intelligence/multi_source_fetch.py`. Reserve every attempt before
dispatch in the durable external journal at `store.external_path`. Never reset
the journal. Keep all in-scope code and documentation repairs within the single
package-wide repair cycle. Escalate any R2+ repair to a human.

Before spending any attempt, `observe` must verify the original PR #22 base
HEAD, branch `stage6-live-news-probe`, and the entry receipt's `PASS` and frozen
planning digest. Require full offline validation `PASS`, independent read-only
Reviewer `PASS` and separate Pre-Probe Release Checker `PREPROBE_READY` for the
staged snapshot. Repeat those checks on any changed snapshot before resuming.
Dispatch requires explicit `--allow-network` outside CI.

Record sanitized results only. For each `abandoned_after_5_attempts` source,
disclose the `failure_reason` for each of its five attempts and a clear,
non-empty `abandoned_root_cause` explaining why those attempts repeatedly
failed. Keep raw payloads out of Git. API keys, secret access, model calls,
Telegram, scheduling, trading and VPS operations are prohibited. A-share
three-index live coverage stays 0/3 and dated end-to-end live MVP runs stay 0/3.

After all six terminal results, obtain independent final Release Checker
`LOCAL_READY_FOR_PR`. Require exact-head Ubuntu and Windows offline CI to pass
before human merge.

## Historical P4MULTI entry (merged)

Start at human-merged PR #21 (`134db7f56547f4a161f4e9597e5612fe1aabd6e5`) on
`stage5-multi-source-news`. Read Blueprint v1, the frozen
`contracts/p4multi_news_sources.toml` and `docs/P4MULTI_NEWS_SOURCES.md`.
The independent Entry/Prompt Auditor PASS is in `docs/reviews/p4multi-entry.json`.

Use authored RSS XML and JSON payloads for the six free no-key sources
(`fed_press`, `bls_macro`, `hkex_news`, `nvidia_ir`, `sec_edgar`,
`cninfo_disclosure`) with external temporary SQLite stores. Keep attributed
news and the combined brief local. Public receipts carry per-source status,
counts, allowlisted reasons and digests only. Live primary-news verification
remains 0/1 and dated end-to-end live runs remain 0/3; drop any individual live
source after at most 3 failed onboarding attempts. Real requests, credential
access, model calls, Telegram, scheduled runs, trading and VPS remain closed.

Run both offline suites and the P4MULTI scope checks for the candidate snapshot.
Independent read-only review and separate release checking follow the freeze.
Record only the named attestations after freeze. Exact-head Ubuntu and Windows
CI and human merge are required.

## Historical P4NEWS entry (merged)

PR #21 human-merged the offline Federal Reserve primary news RSS parser, SQLite
store, gate and Part 1 brief integration in `market_intelligence/primary_news_brief.py`.
Its contract and evidence remain in `contracts/p4news_primary_news_brief.toml`
and `docs/P4NEWS_PRIMARY_NEWS_BRIEF.md`.

## Historical P4IDX entry (merged)

PR #20 human-merged the offline three-index gate, private SQLite projection and
three-part brief. Its contract and evidence remain available in
`contracts/p4idx_369_brief_evidence.toml` and `docs/P4IDX_369_BRIEF_EVIDENCE.md`.

## Historical P4KEY entry (merged)

### P4KEY: Zero-cost 369 archive candidate

Start from human-merged PR #18 at 12ee586. Read Blueprint v1 and
contracts/p4key_369_index_readiness.toml, then
docs/P4KEY_369_INDEX_READINESS.md. The older policy, profile and state record
preserve historical scope and closed runtime. No real requests are approved.
Use the existing staged-snapshot tooling, independent Reviewer and Release
Checker, Ubuntu/Windows CI and human merge. Never read or store keys.

## Historical P4FED entry (closed)

Start from merged PR #16. Read Blueprint v1, the P4FED contract, canonical
state, policy and docs/P4_LIVE_SOURCE_READINESS.md. Independently audit the
named plan before implementation and the exact staged candidate before
pre-probe release. Only one fresh exact Board RSS GET is in scope. Reserve
durably before dispatch; no retries or raw payload retention. Require final
independent release, exact-head Ubuntu/Windows CI and manual merge.

Mainland source rights remain unresolved. No mainland requests, model,
Telegram, scheduler, trading or VPS. One bounded in-scope repair at most.

## Historical P4CORE entry (not current authority)

Use only this public repository, Blueprint v1, project-state/state.json and
the active P4CORE contract. Start from human-merged #15. Keep all historic
five-index receipts and the separate local operator worktree unchanged.

The user selected free, no registration and no key: the three named A-share
indices and one permitted primary news/disclosure/official event source
are required. KOSPI and SP500 are optional context and cannot satisfy a
core slot. Implement a versioned offline evidence preflight and test actual
gate behavior. Offline samples cannot attest rights or live readiness.

No real requests, model calls, Telegram, scheduling, trading or VPS. Use
the repo's existing validations and CI with disjoint native Builders, an
independent Prompt Auditor and Reviewer, and a separate Release Checker.
Only named receipts follow the snapshot. One consolidated in-scope repair;
unknown findings or a second BLOCK escalate. Push one PR only after local
release, confirm exact-head jobs, and wait for human merge. No direct merge.

For the explicitly authorized PR16 CI repair only, follow the contract's
ci_repair section. Keep failed CI and prior reviews in Git history. Run the
entire offline governance and product suites before fresh independent review,
release checking, and exact-head CI on the same PR.
