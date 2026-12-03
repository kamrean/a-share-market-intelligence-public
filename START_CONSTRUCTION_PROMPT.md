# P4MULTI Multi-Source Primary News Matrix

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
