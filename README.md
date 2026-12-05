# A-Share Market Intelligence

A read-only market intelligence and strategy research system focused on A-shares,
with lighter coverage of Korean and US markets.

The planned pipeline collects source-linked market data and news, tracks events
and capital flows, and produces evidence-backed daily research reports. Facts,
inferences and conditional scenarios remain distinct. It does not trade or manage
a portfolio, and it does not promise investment returns.

## Current Status

See [delivery status](project-state/DELIVERY_STATUS.md) for current milestones,
blockers and next steps. **P4FIRSTDATA** completed `9/9` bounded requests.
The operator manually confirmed that all `3/3` A-share index closes for
`2026-12-04` exactly matched the official exchange closes. The
[sanitized observation](docs/evidence/p4firstdata-observation.json) records
`4/4` live-verified primary news sources including recovered `nvidia_ir`,
`2/2` recovered `bls_macro` monthly series and permanent abandonment of
`sec_edgar`. The [daily runner](market_intelligence/daily_live.py) produced a
private no-model brief outside Git. It recorded `product_model_enabled = false`
and `telegram_delivery_enabled = false`. Dated live MVP runs remain `0/3`.
See the [package notes](docs/P4FIRSTDATA_DAILY.md) and
[historical contract](contracts/p4firstdata_daily.toml).

**Run the offline research demo** with Python 3.12 from the checkout:

```text
python -B -m market_intelligence.mvp demo
```

No API key or extra Python package is needed. The demo uses authored fixtures to
produce a sourced three-part local report, a linked correction and simulated
delivery. Use `demo --json` for a structured result. No real requests or account
access; the workspace is temporary.

PR #15 merged the offline demo and Tencent optional-field compatibility.
PR #16 merged the three-index engineering profile; historical reports retain
their original denominators.
The [current MVP profile](docs/P4CORE_ACCEPTANCE.md) requires three A-share
indices and permitted primary news; KOSPI and SP500 are optional context.
Run the offline readiness preflight with:

```text
python -B -m market_intelligence.mvp_core preflight
```

At the PR #23 base, live-verified A-share index coverage was 0/3. Normal collection, model
research, Telegram, trading and VPS are not enabled. The bounded P4FED
checkpoint has a [source audit](docs/P4_LIVE_SOURCE_READINESS.md) and a
[sanitized result](docs/evidence/p4fed-observation.json). A news observation
does not count as an end-to-end run or grant runtime permission.

For authored RSS response cases and the latest documented source-rights gaps,
see the [offline diagnosis](docs/P4DIAG_OFFLINE_RSS.md). This diagnostic does
not contact a source or recover the original failed response.

[369 archive readiness](docs/P4KEY_369_INDEX_READINESS.md) covers the three
required benchmarks. An API key on a zero-cost plan can be eligible, but the
adapter's bounded request plan and authored checks are not live observation
or permission. Do not set a key for the offline demo or tests.

P4IDX was human-merged in PR #20 (`134591e`). It connects authored 369 responses
for two completed sessions to a private SQLite store and a three-part daily
brief. Missing or conflicting required index evidence blocks rendering. Public
receipts preserve coverage and official comparison labels. See the
[P4IDX evidence package](docs/P4IDX_369_BRIEF_EVIDENCE.md).

P4NEWS was human-merged in PR #21 (`134db7f`). It adds authored Federal Reserve
RSS metadata to Part 1 of that brief with text-free public receipts. See the
[P4NEWS package](docs/P4NEWS_PRIMARY_NEWS_BRIEF.md).

P4MULTI was human-merged in PR #22 (`ae53521`). It extended the offline Part 1
news pipeline to six free no-key sources
(`fed_press`, `bls_macro`, `hkex_news`, `nvidia_ir`, `sec_edgar`,
`cninfo_disclosure`) with external SQLite persistence, per-source degradation,
hard conflict blocking and text-free public receipts. Its offline contract set
a three-attempt limit for future onboarding. At merge, live primary-news
verification stood at 0/1 and dated end-to-end live runs at 0/3. See the
[P4MULTI multi-source notes](docs/P4MULTI_NEWS_SOURCES.md).

P4LIVENEWS was human-merged in PR #23 (`7413f1b`). Its six-source probe
verified CNINFO disclosures, Federal Reserve press releases and HKEX news.
NVIDIA, SEC EDGAR and BLS each exhausted five attempts. The probe used 18 of
30 requests and its allowance is closed. See the
[sanitized observation](docs/evidence/p4livenews-observation.json),
[historical contract](contracts/p4livenews_probe.toml),
[probe notes](docs/P4LIVENEWS_PROBE.md),
[bounded fetcher](market_intelligence/multi_source_fetch.py) and
[governance checks](tools/governance_p4livenews.py).

P0-P4M are human-merged in this public repository. Stage1 retains source gaps;
Stage2 core and the Stage3-7 offline engineering foundation are merged.
P4 adds local three-part reports, an append-only ledger, linked corrections and
simulated delivery safeguards. It does not complete the research MVP, full
Stage8 or verify live model/Telegram integration.

Merged P4C implements a configurable offline workflow before final model hookup.
It connects variable authored scenarios, bounded research, local reports and
persistent task/ledger operations. No external permission is enabled.
The [offline plan](docs/OFFLINE_WORKFLOW_PLAN.md), historical
[live integration plan](docs/LIVE_INTEGRATION_PLAN.md) and
[prerequisite register](docs/evidence/live-integration-prerequisites.json)
separate free-source rights, implementation, actual observations and account
choices. Unknown account status means not established, not proof of absence.
Final operational integration must pin those choices and its audited scope.
See [Blueprint v1](BLUEPRINT.md), [P4 methods](docs/P4_METHODS.md) and
[canonical state](project-state/state.json) for scope and lifecycle status.

The local foundation includes bounded RSS capture, offline market CSV parsing,
an SQLite provenance store, strict timestamps, domain-specific evidence checks,
immutable reference bundles, retention and hash-verified replay. The earlier
fixed five-index profile recorded 0/5 live-verified. The
historical P4B BaoStock receipt records no usable daily rows or validated
symbols. Its allowance is closed; it did not advance five-index acceptance.
This is an unresolved access and rights gap, not five failed requests.
The [source matrix](docs/SOURCE_MATRIX.md) records candidate sources and limits.
The [probe record](docs/evidence/p1-source-probe.json) records the actual probe
status, including when it has not run. An RSS result cannot satisfy index coverage.

P1's original official Federal Reserve press observation remains historical.
P4S's one official-news request is completed and its allowance consumed. General
retrieval stays disabled. P4I closes both historical probe and preparation gates.
P4S left BaoStock disabled pending rights/transport clarification; the bounded
P4B exception below does not reopen historical gates. See the historical
[bounded source plan](docs/FREE_SOURCE_COLLECTION.md). Market normalization
fixtures are synthetic. The paid-provider boundary is disabled, not connected.
Scheduling, live models, real Telegram, trading and VPS remain outside P4.
Local report rendering and fake delivery are explicitly synthetic, not connected.

This repository began as a sanitized import, documented in
[the publication manifest](docs/PUBLICATION_PROVENANCE.json). Historical P0
receipts are preserved unchanged; [P0 merge evidence](docs/reviews/p0-merge.json)
[P1 merge evidence](docs/reviews/p1-merge.json) and
[P2 merge evidence](docs/reviews/p2-merge.json) and
[P3 merge evidence](docs/reviews/p3-merge.json) and
[P4 merge evidence](docs/reviews/p4-merge.json) and
[P4L merge evidence](docs/reviews/p4l-merge.json) and
[P4C merge evidence](docs/reviews/p4c-merge.json) and
[P4S merge evidence](docs/reviews/p4s-merge.json) and
[P4E merge evidence](docs/reviews/p4e-merge.json) and
[P4I merge evidence](docs/reviews/p4i-merge.json) and
[P4N merge evidence](docs/reviews/p4n-merge.json) and
[P4M merge evidence](docs/reviews/p4m-merge.json) record actual public closeout.

[Canonical state](project-state/state.json) and local review receipts describe
the frozen pre-publication snapshot. `NOT_RUN_AT_SNAPSHOT` is not the live GitHub
status. Subsequent exact-head runs, protection checks and merge evidence belong
on the public pull request. Future live integration and MVP acceptance require
this package's human merge and their own reviewed scope; no later external work
is authorized implicitly.

## Anonymous NBS Ingestion

The [P4N plan](docs/NBS_EVIDENCE_INGESTION.md) groups anonymous official NBS RSS
collection, bounded normalized metadata retention and provenance-bound evidence
composition. The user excludes registration and API keys; keyed candidates are
not current integrations. All five fixed benchmarks remain0/5 live-verified.

P4N's exact one-shot was independently reviewed, released and executed before
PR11 was human-merged. The result was FAILED/content_length, with0 observed body
bytes and no capture/parse/composition. The receipt does not identify which header
check failed; it is not proof that the remote feed was empty or simply too large.
Its allowance is consumed. P4M closes the NBS collection gate alongside the old
Fed probe/preparation gates. General collection, models, Telegram, trading,
scheduler and VPS stay disabled.
No article or attachment is followed. Raw XML and descriptions are not retained.
Only explicitly attributed NBS items with known publication timezone and safe
locators can enter retained normalized metadata. Missing attribution/time fields
are rejection counts, not invented values or an accepted empty-event day.

The new normalized_only policy class keeps normalized titles subject to an expiry
while denying raw retention. Actual acquisition and request IDs remain bound to
the subsequent private historical-replay composition. Metadata hashes cannot
reconstruct the discarded raw feed or prove its underlying assertions. Actual
observations, including failed requests or no eligible items, must remain visible
and cannot authorize retries or promote index/research/MVP acceptance.

Historical NBS commands include `collect`, `status`, `compose` and `sweep`.
Collection is now blocked by the active gate; a later branch or opt-in flag cannot
renew its allowance. This package does not execute any of these commands or read
their private store. The non-collection commands never fetch. Missing, expired or corrupt stores
are not recreated to renew collection. All public command output is sanitized;
private evidence is not exported. Cleanup preserves request history and hashes.
The [observation receipt](docs/evidence/p4n-nbs-observation.json) distinguishes
NOT_RUN, RECORDED, FAILED and UNKNOWN without claiming source completeness.

Every completion report now separates earlier completed work, this package's
completed work and remaining work. See [PR11 merge evidence](docs/reviews/p4n-merge.json).

## Daily Market Evidence

The [P4M plan](docs/DAILY_MARKET_EVIDENCE.md) connects bounded supplied daily
responses to existing market-domain computation in one offline work package.
It targets the two documented mainland mappings without shrinking the five-index
goal. Unknown publication time remains unknown: an observation after a closed
session is not a reconstructed publication instant or proof of finality.

Actual transport provenance must be distinguished from documentation links.
Caller-provided records, source-policy declarations and hashes do not prove
acquisition or entitlement. There is no SDK, collector, runtime-store importer,
new source request, model or delivery permission. Authored test input coverage
does not change0/5 live verification, and the existing synthetic consumers remain
separate. Full MVP still needs genuine source/research/private-delivery evidence.

## Bounded Mainland Observation

The [P4B plan](docs/BAOSTOCK_LIVE_EVIDENCE.md) integrates an explicitly authorized
anonymous two-index test, pinned optional SDK dependencies and the existing
daily-market computation. It allows one independently reviewed/released session,
at most12 protocol requests, no retry or paid/keyed access. The SDK's public TCP
channel is unencrypted and unauthenticated; no HTTPS acquisition is claimed.

The user's results-only retention requirement is enforced by keeping all market
payloads and intermediate values in bounded memory, never disk/stdout/Git.
After same-process calculation and verification they are discarded; only sanitized
run IDs, counts, hashes, limitations and durable request-accounting metadata remain.
These hashes cannot recreate a retained dataset. Unknown publication/finality and
the other three index gaps remain explicit. This does not enable models, Telegram,
scheduling, trading or VPS, or satisfy live research/MVP acceptance.

The base offline application remains stdlib-only. P4B uses a separate optional
[dependency lock](requirements-baostock.lock) and [SDK manifest](config/p4b_sdk_manifest.json)
in an isolated CPython3.12 environment; do not install globally or use unpinned
source distributions. Installation and offline tests do not authorize collection.
The active contract, actual pre-probe release and CLI opt-in must all agree before
`python -m market_intelligence.baostock_capture observe --allow-network` can run.
`python -m market_intelligence.baostock_capture status` returns sanitized metadata
only and never fetches. Deleting the journal to repeat a test is not supported.
The actual [observation receipt](docs/evidence/p4b-market-observation.json), when
present, records success, partial results, failure or unknown outcome honestly.

## Retained Evidence Preparation

The [P4E preparation plan](docs/EVIDENCE_PREPARATION.md) defines a local boundary
for already captured official-news evidence. It preserves real source identity
and capture/publication/first-seen times; local historical processing is not
a new live observation. Typed Facts and deduplication do not produce an accepted
research bundle or allow real data into the synthetic research/report APIs.

P4E's separately reviewed local preparation ran before its human merge. Its
[immutable result](docs/evidence/p4e-preparation.json) prepared20 inputs, with8
eligible and12 stale at the original observation point. P4I does not repeat it:
the historical `preparation prepare` command is now blocked by the active gate.
The old command never creates or changes that store, fetches content or reads credentials.
Expired or unavailable content remains unavailable; the public diagnostic output
contains counts/IDs/hashes and limitations, not news titles or private paths.
See the immutable [P4S observation](docs/evidence/p4s-source-probe.json): its feed
result is degraded, news freshness remains BLOCK and live benchmarks remain0/5.
Do not delete the input store to renew a request allowance. P4E does not run
retention cleanup; the historical collection tool's explicit sweep is separate
from this read-only preparation operation. P4E did not test or enable BaoStock.

## Mode-Safe Evidence Composition

The [P4I plan](docs/REAL_EVIDENCE_COMPOSITION.md) adds a separate, pure in-memory
composition boundary for caller-supplied real-source Facts. Their source mode
remains `live_observation`, while processing is explicitly `historical_replay`.
Original evidence times and source identities are preserved. This is not a new
live run, a collector, a runtime-store importer or a research/report dispatcher.
The legacy synthetic APIs, scenarios and demos remain separate and unchanged.

Source-policy assessments are specific to a source, operation and personal local
research purpose. Applicable retention and local-analysis rights must permit the
current operation; unknown future model/delivery rights do not independently
block local composition, but those operations remain disabled. A caller-supplied
policy is an auditable specification, not proof of entitlement or authenticity.

Retention is checked against actual processing time, including on verification.
Missing mappings, calendars, constituents, benchmark data and flow remain visible
gaps, not synthetic replacements or zero-filled successes. Input-domain results
do not change operational readiness: it remains `BLOCKED_EXTERNAL_PREREQUISITES`,
with no permission grant, no new live runs and0/5 live-verified benchmarks.

There is no new CLI, export or persistent store for these bundles. Existing
research and publication entrypoints reject their distinct schema. A later
reviewed importer must bind actual acquisition, source identity and rejection
records before genuine research can consume real evidence. Current tests use
authored real-shaped inputs, not actual observations. Source selection and the
final model/private-delivery integration remain outstanding.

## Configurable Offline Workflow

Python 3.12 and the standard library are sufficient; no model account or key is
needed. Run all commands from the checkout. Replace angle-bracket placeholders
with absolute paths outside every Git checkout. The workspace is a directory;
case/report arguments are files. Existing export targets are never overwritten.

```text
python -m market_intelligence.workflow example --output <absolute-case.json>
python -m market_intelligence.workflow validate --input <absolute-case.json>
python -m market_intelligence.workflow run --input <absolute-case.json> --workspace <absolute-workspace-directory> --task-key example-1
python -m market_intelligence.workflow status --workspace <absolute-workspace-directory>
python -m market_intelligence.workflow export --workspace <absolute-workspace-directory> --report-id <report-id> --output <absolute-report.txt>
python -m market_intelligence.workflow correct --workspace <absolute-workspace-directory> --report-id <report-id> --reason "Clarification of the offline scenario scope."
```

The case contains `payload`, `methods`, `entities`, `research_config`, `responses`
and `publication_config`, with an explicit synthetic label and schema version.
Use the exported example as the schema reference. Changes to facts require their
content hashes and claim evidence references to match; changed claims need new
exact-content reviewer digests. Invalid or unsupported claims are rejected, not
silently repaired. Research responses are authored scripts, not actual AI output.
Inputs may vary within the bounded schema; the old fixed demos remain unchanged.

`run` persists task intent before work and uses the same workspace's budget and
append-only publication ledger. Repeating a completed task key with identical
input returns its original verified report without new research. Changed intent
fails. Research/publication configurations are pinned per workspace. Do not use
new workspaces to evade quotas; budgets are not global across separate stores.
There are at most32 tasks and16 MiB of workflow state, plus separately bounded
budget/report stores. Input and individual stored/exported records are bounded.

`status` reads recorded task state without creating or resetting stores. It does
not claim current ledger health or remote delivery; `export` revalidates the
current ledger. Interrupted reservations and blocked tasks remain visible and
are not automatically retried. Missing/corrupt stores require investigation,
not deletion, implicit recreation or budget refunds. Explanatory corrections
append to the current lineage leaf; they cannot rewrite factual claims.
Correction notes are selected from fixed non-factual explanations: offline scope,
authored responses versus model output, or simulated acknowledgements versus
real delivery. Arbitrary replacement facts in a correction note are rejected.

Optional explicit `simulate-delivery --workspace <absolute-workspace-directory>
--report-id <report-id>` exercises the local fake transport only. The default
run does not dispatch, and this simulation never contacts Telegram. Failed or
unknown simulated outcomes persist across restarts and prevent blind retries.

This is engineering verification, not live research acceptance. Model hookup
is intentionally last, with zero authorized paid budget. Free sources still
need compatible rights and genuine observations; private Telegram credentials
and actual send remain unverified. Never place credentials in a case or Git.

## Local Reports and Delivery Safeguards

P4 connects the fixed authored P3 synthetic demo to three ordered report parts:
news/events, benchmarks/flow/turnover, and sectors/approved impact claims.
The historical P4 publication boundary recomputes the original fixed demo. P4C
also accepts its separate strictly verified configurable synthetic envelope,
not arbitrary live model output. Every report preserves
evidence, historical as_of, gaps, limitations and research fingerprints.

A separate external SQLite ledger stores immutable research before simulated
delivery. Corrections append a new identity linked to the previous lineage leaf.
Durable chunk identities, sequential sends and persistent limits handle duplicate,
failed and unknown outcomes without automatic retries of ambiguous sends.
The live Telegram adapter is unavailable and reads no credentials.

```text
python -m market_intelligence.publication demo
```

This command uses temporary external stores and no network. Its local report,
linked correction and fake delivery records are offline engineering evidence,
not a real Telegram test, live research, forward observation or accuracy proof.
See [raw demo evidence](docs/evidence/p4-demo.json) and
[the readable sample](docs/evidence/p4-report.txt).

Full MVP remains pending permitted three-index/primary-source access, genuine model runs,
three dated end-to-end live runs, human claim-support assessment and an authorized
private Telegram test/correction. Those are a grouped live-integration acceptance
task, not a reason to fabricate observations or proceed directly to VPS.

## Research Foundation

P3 adds strict claim provenance and a fixed researcher/reviewer/editor protocol.
At most two research/review rounds are permitted. Every selected claim needs
an exact-content review; the editor cannot introduce or rewrite approved claims.
Live adapters remain disabled and never fall back to fabricated successful runs.

A bounded external SQLite budget store reserves calls and token allowances
before dispatch, persists run/day accounting across restarts and fails closed
on unknown usage. This is not a distributed quota service or exact dollar billing.
The demonstration uses an ephemeral store and authored synthetic responses:

```text
python -m market_intelligence.research demo
```

Evaluation separates citation validity from actual semantic support and keeps
missing entailment/usefulness assessments unassessed. T+1/T+3/T+5 calculations
use explicit mapped-market sessions, a pinned anchor and benchmark, and disclose
missing or immature outcomes; descriptive returns do not demonstrate profit.
The [P3 methods](docs/P3_METHODS.md) define denominators and limitations.
The [actual demo sample](docs/evidence/p3-demo.json) is synthetic engineering
evidence, not a model-quality test or a genuine observation window.

## Local Workflows

The P2 offline command uses fixed authored fixtures, reads no credentials and
makes no network requests or persistent writes:

```text
python -m market_intelligence.intelligence demo
```

Its envelope separates actual `run_id` / `generated_at` from historical fixture
`as_of`. The content-addressed result is under `bundle.content`; inspect `status`,
the six `domains`, `live_market_coverage` and `readiness` together. A synthetic
DEGRADED result is expected when optional flow is unavailable. The committed
[demo record](docs/evidence/p2-demo.json) identifies actual execution status.
Verify bundles with `verify_bundle` and the original inputs/configuration. Keep
raw CLI JSON when exporting evidence: numeric representations participate in
the Python canonical hash and must not be coerced by another runtime.

Methods include explicit-universe breadth and turnover, equal-weight sector
returns and rank change over complete declared session windows. Missing history
is `insufficient_history`. Source-linked news groups retain all member IDs and
visible ranking factors; mapping ambiguity stays unresolved. Event states never
infer confirmation from elapsed time. Outcome, expected impact and measured
reaction are separate. See [the method boundaries](docs/P2_METHODS.md) and the
versioned configuration for formulas, universes and limitations.

Sector rotation compares equal-weight returns over the last L sessions with the
preceding nonoverlapping L-session window; it needs 2L+1 closes for every declared
member. Relative turnover divides the current universe total by the mean of the
previous L totals. Rank ties use sector IDs; zero/missing baselines remain null.
News priority uses authority points A=4/B=2/C=0, plus one for unambiguous mapping,
times step decay 2^(-floor(age/half_life)). It is not a truth/profit probability.

Prerequisites for these legacy offline workflows: Git and Python3.12, stdlib only.
P4B's optional isolated SDK dependencies are separate, as described above.
Run from the checkout, using an absolute SQLite **file** path outside every Git
checkout. Use a separate persistent store for real observations so restarting a
process cannot reset that store's daily accounting. Multiple independent stores
are not a system-wide quota service and must not be used to evade limits.

```text
python -m market_intelligence demo --store <absolute-external-demo.sqlite> --task-key demo-1
python -m market_intelligence replay --store <absolute-external-demo.sqlite> --capture-id <capture-id> --parser-version rss-v1
python -m market_intelligence sweep --store <absolute-external-live.sqlite>
```

The demo makes no network requests and labels its authored fixtures
`synthetic_test`. Replay labels records `historical_replay`; it cannot recreate a
past live observation. Probe requires explicit opt-in, current audited permission,
the exact permitted destination and available request budget. It does not follow
feed links, use account credentials, or activate paid providers.

JSON output retains run IDs, UTC times, request/parse denominators, capture IDs
and evidence-gate gaps. Exit code zero means the operation completed, **not** that
market readiness passed; inspect `gate.status`, `mode` and `readiness` together.
Capture IDs identify immutable versions whose metadata contains content and
response hashes; output does not include raw payloads or private store paths.
Reuse the same task key to read a completed result without another dispatch.
Unknown request usage stays reserved and blocks new dispatch for that UTC day.

Limits are two attempts/run, twelve/day/store, one retry, one active lease,
512000 response bytes, ten seconds/attempt and at most 10 MiB for store files.
The Fed raw capture expires after 24 hours. Read paths reject expired payloads;
`sweep` removes eligible raw/normalized content and leaves provenance tombstones.
No background scheduler runs the sweep, so the operator must invoke it.

## Local Validation

PR #24's `.github/workflows/governance.yml` runs the full governance and product
test suites, both smoke checks below, and `git diff --check`. For the historical
P4LIVENEWS regression, CI runs `tools/governance_p4livenews.py` in a separate
detached checkout pinned to `7413f1b`. CI also checks that closed probes refuse
runtime authorization under `--ci`. All checks run without live data requests
or reads of `DATA369_API_KEY`.

```text
python -m unittest discover -s tests/governance -p test_*.py -v
python -m unittest discover -s tests/product -p test_*.py -v
python -B -m market_intelligence.mvp demo --json
python -B -m market_intelligence.mvp_core preflight
git diff --check
```

P4B PR13 is merged. Its login failed before any validated response. The
subsequent P4D and operator probes are closed historical diagnostics, not
permissions or ready integrations. Their outcomes and exhausted quotas remain
unchanged. See [the historical recovery plan](docs/BAOSTOCK_PROTOCOL_RECOVERY.md).

The P4FIRSTDATA capture ran at `c71089a` before alignment with PR #24. Its
now-closed procedure required base, branch, entry verdict and digest checks
before each reservation, plus offline validation, independent review and
pre-probe release for the staged snapshot. PR #24 alignment retired
`tools/governance_contract.py` from CI. `market_intelligence/daily_live.py`
continues to refuse live re-dispatch.

## Review and Publication

One coordinator and bounded Builders use disjoint file ownership; independent
read-only agents audit the prompt, implementation and release. CI is additional
validation, not independent review. A local `LOCAL_READY_FOR_PR` result is not
remote CI, human merge, source completeness or deployment authorization.

The public target is `kamrean/a-share-market-intelligence-public`. Main requires
pull requests and both named GitHub Actions governance checks, including for
administrators. Force pushes, deletion and auto-merge are disabled. For a sole
maintainer, GitHub required approving review count is zero; independent agent
review and human merge remain procedural gates, not enforcement of merger identity.

Read [the construction entrypoint](START_CONSTRUCTION_PROMPT.md) before changes.
Only named legacy references are consulted; private history, credentials and raw
runtime artifacts are not imported. Public visibility does not add a license.
