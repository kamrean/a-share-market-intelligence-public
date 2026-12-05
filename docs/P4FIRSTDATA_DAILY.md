# P4FIRSTDATA First Daily Live Data

P4FIRSTDATA is the Tier-D package on `stage7-first-daily-live`, based on
human-merged P4LIVENEWS PR #23 (`7413f1b988f1ec3648d1dc792f3d51f4279683e4`).
The [daily runner](../market_intelligence/daily_live.py) combines two A-share
sessions with verified primary news for a private three-part brief. The
[frozen contract](../contracts/p4firstdata_daily.toml) governs operation
`p4firstdata-daily-20261205-v1`.

## Read-only request budget

Each row permits **one HTTPS request**. The nine-request ceiling covers three
index requests, three core news requests and three non-blocking final retries.
Each index GET covers both sessions in one query with `start_date=2026-12-03`
and `end_date=2026-12-04`.

| Budget | Target | Fetch host | Method and path | Request detail |
| --- | --- | --- | --- | --- |
| 369 archive | Shanghai Composite (`000001.SH`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sh000001`, both sessions |
| 369 archive | Shenzhen Component (`399001.SZ`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sz399001`, both sessions |
| 369 archive | ChiNext (`399006.SZ`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sz399006`, both sessions |
| Core news | `cninfo_disclosure` | `www.cninfo.com.cn` | POST `/new/hisAnnouncement/query` | Read-only announcement query |
| Core news | `fed_press` | `www.federalreserve.gov` | GET `/feeds/press_all.xml` | Board press releases |
| Core news | `hkex_news` | `www.hkex.com.hk` | GET `/Services/RSS-Feeds/News-Releases?sc_lang=en` | English news releases |
| Final retry | `nvidia_ir` | `nvidianews.nvidia.com` | GET `/releases.xml` | Accept only the official item URL prefixes listed below |
| Final retry | `sec_edgar` | `data.sec.gov` | GET `/submissions/CIK0001045810.json` | Send a clean, non-noreply SEC `User-Agent` |
| Final retry | `bls_macro` | `api.bls.gov` | POST `/publicAPI/v1/timeseries/data/` | Free, keyless v1 JSON for `CUUR0000SA0` and `CES0000000001` together |

Only the approved 369 index transport may read `DATA369_API_KEY` into memory
and send it as `X-API-Key` to `api.369.top`. Keep the key out of return
values, exceptions, logs, SQLite, briefs, receipts and Git.

NVIDIA item URLs may begin with `https://nvidianews.nvidia.com/`,
`https://investor.nvidia.com/` or `https://blogs.nvidia.com/`. These prefixes
validate item metadata. Dispatch is limited to the seven fetch hosts in the
table. Reject private DNS addresses and redirects. Limit each fetched body
and its decompressed output to 2,097,152 bytes each, transport time to 15
seconds and freshness to 2,678,400 seconds.

## Approvals and reservations

The [shared governance entrypoint](../tools/governance_contract.py) selects
the frozen contract with `--contract contracts/p4firstdata_daily.toml`. The
[single append-only review ledger](reviews/p4firstdata-ledger.json) records
four distinct valid agent UUIDs, one per independent read-only role.

| Role | Required verdict | What it binds |
| --- | --- | --- |
| Entry/Prompt Auditor | `PASS` before implementation | Digest of the frozen `AGENTS.md`, `START_CONSTRUCTION_PROMPT.md` and contract, plus the contract's own SHA-256 |
| Reviewer | `PASS` before reservation | Exact staged protected snapshot after full offline validation passes |
| Pre-Probe Release Checker | `PREPROBE_READY` before reservation | Same validated and reviewed snapshot |
| Final Release Checker | `LOCAL_READY_FOR_PR` | Reviewed snapshot and terminal `COMPLETED` observation |

Before **each reservation**, recheck the original PR #23 base HEAD and branch,
entry verdict and both digests, full offline validation `PASS`, Reviewer
`PASS` and pre-probe `PREPROBE_READY`. A missing, blocked or mismatched
receipt stops the operation before it spends a request. Live dispatch requires
explicit `--allow-network`. Refuse `--ci`, a set `CI`, `GITHUB_ACTIONS` or
`SSLKEYLOGFILE`, and custom callbacks, clocks or journals in live mode.

Reserve each request on disk before dispatch in the durable journal for
`p4firstdata-daily-20261205-v1`. Resolve it through `store.external_path`
outside every Git checkout. Failures, timeouts, interruptions and unknown
outcomes consume reservations. Keep the journal across repairs and restarts
and preserve PR #23's separate journal.

Any change to the protected snapshot requires fresh full offline validation,
independent review and pre-probe release. The single repair cycle covers code
and documentation together. Dispatch grants no code edits. Escalate to a
human before a second cycle or any R2+ code repair.

## Private brief and public evidence

Persist 369 bars through `IndexBarStore` and evaluate them with
`evaluate_369_market`. The three symbols across two sessions yield at most
six provider archive cells. Record `official_comparison = NOT_COMPARED`
unless the values have been separately compared. Persist normalized
`SourcedNewsItem` records through `MultiSourceNewsStore` and evaluate them
with `evaluate_multi_source_news`. Only verified news sources advance live
primary news coverage. A successful BLS retry counts solely as `macro_data`
and never as news `live_verified`.
Accept monthly BLS observations only from the `as_of` month or the prior two
calendar months (`0 <= lag <= 2`), rejecting older observations as
`stale_macro_series` and rejecting future months.

The final retry sidecar permits one attempt per source. If a source fails
again, record `permanently_abandoned` and a clear, non-empty
`abandoned_root_cause` explaining the repeated failure. That failure does
not block the core brief or authorize another attempt.

Render the brief deterministically without a model. Its three parts cover
sourced news and upcoming events, indices and available flow or turnover,
and sector context with any gaps disclosed. Resolve the private brief location
through `store.external_path` and keep it and the data stores outside every
Git checkout.

Publish only sanitized outcomes in the
[public observation](evidence/p4firstdata-observation.json). Exclude keys
and other secrets, raw payloads, index levels, changes and returns, article
titles and headlines, URLs, cookies and local filesystem paths.

## Release and MVP boundary

After the terminal observation and final release verdict, require offline
`governance_contract.py gate --contract contracts/p4firstdata_daily.toml --ci`
to pass. Ubuntu and Windows CI must pass on the exact PR head before human
merge. Both run the offline suites and the contract's `check`, `snapshot`
and `gate` commands with `--ci`, with zero live requests and zero reads of
`DATA369_API_KEY`. Roll back through a reviewed revert on the protected
human-merge path. Never delete, move or reset the journal to replenish a budget.

Dated end-to-end live MVP runs stay **0/3**. The next package owns the Gemini
product adapter for research, review and editing. An operator-local interactive
model draft is outside product acceptance. Private Telegram delivery is
deferred to the final step. Paid services, product model API calls, scheduled
collection, trading, broker operations, VPS operations and automatic merge
remain prohibited.
