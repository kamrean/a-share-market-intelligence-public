# P4FIRSTDATA First Daily Live Data

P4FIRSTDATA was the Tier-D package on `stage7-first-daily-live`, based on
human-merged P4LIVENEWS PR #23 (`7413f1b988f1ec3648d1dc792f3d51f4279683e4`).
The [daily runner](../market_intelligence/daily_live.py) combined two A-share
sessions with verified primary news for a private three-part brief. The
[historical contract](../contracts/p4firstdata_daily.toml) governed operation
`p4firstdata-daily-20261205-v1`.

## Read-only request budget

Each row authorized **one HTTPS request**. The nine-request ceiling covered three
index requests, three core news requests and three non-blocking final retries.
Each index GET covered both sessions in one query with `start_date=2026-12-03`
and `end_date=2026-12-04`.

| Budget | Target | Fetch host | Method and path | Request detail |
| --- | --- | --- | --- | --- |
| 369 archive | Shanghai Composite (`000001.SH`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sh000001`, both sessions |
| 369 archive | Shenzhen Component (`399001.SZ`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sz399001`, both sessions |
| 369 archive | ChiNext (`399006.SZ`) | `api.369.top` | GET `/api/a/stock/day_kline` | `code=sz399006`, both sessions |
| Core news | `cninfo_disclosure` | `www.cninfo.com.cn` | POST `/new/hisAnnouncement/query` | Read-only announcement query |
| Core news | `fed_press` | `www.federalreserve.gov` | GET `/feeds/press_all.xml` | Board press releases |
| Core news | `hkex_news` | `www.hkex.com.hk` | GET `/Services/RSS-Feeds/News-Releases?sc_lang=en` | English news releases |
| Final retry | `nvidia_ir` | `nvidianews.nvidia.com` | GET `/releases.xml` | Accept only HTTPS items on the official hosts listed below |
| Final retry | `sec_edgar` | `data.sec.gov` | GET `/submissions/CIK0001045810.json` | Send a clean, non-noreply SEC `User-Agent` |
| Final retry | `bls_macro` | `api.bls.gov` | POST `/publicAPI/v1/timeseries/data/` | Free, keyless v1 JSON for `CUUR0000SA0` and `CES0000000001` together |

Only the approved 369 index transport had permission to read `DATA369_API_KEY`
into memory and send it as `X-API-Key` to `api.369.top`. The contract excluded
the key from return values, exceptions, logs, SQLite, briefs, receipts and Git.

NVIDIA item metadata allowed HTTPS on `nvidianews.nvidia.com`,
`investor.nvidia.com` and `blogs.nvidia.com`. The contract limited dispatch
to the seven fetch hosts in the table and rejected private DNS addresses and
redirects. It capped each fetched body and its decompressed output at
2,097,152 bytes each, transport time at 15 seconds and freshness at 2,678,400
seconds.

## Approvals and reservations

`tools/governance_contract.py` enforced the pre-PR #24 execution anchored at
`7413f1b`. Commit `c71089a65f099ae9c8a2e54409f8e064727b77e8` records its
four independent approvals in the [review ledger](reviews/p4firstdata-ledger.json).
Alignment with PR #24 (`1dc6ecb`) retired that entrypoint in favor of the
[lightweight CI workflow](../.github/workflows/governance.yml). On `main`,
`market_intelligence/daily_live.py` fails closed against live re-dispatch
because it requires snapshot authorization from the retired entrypoint.

| Role | Required verdict | What it binds |
| --- | --- | --- |
| Entry/Prompt Auditor | `PASS` before implementation | Digest of the frozen `AGENTS.md`, `START_CONSTRUCTION_PROMPT.md` and contract, plus the contract's own SHA-256 |
| Reviewer | `PASS` before reservation | Exact staged protected snapshot after full offline validation passes |
| Pre-Probe Release Checker | `PREPROBE_READY` before reservation | Same validated and reviewed snapshot |
| Final Release Checker | `LOCAL_READY_FOR_PR` | Reviewed snapshot and terminal `COMPLETED` observation |

Before **each reservation**, the gate required the original PR #23 base HEAD
and branch, the entry verdict and both digests, full offline validation
`PASS`, Reviewer `PASS` and pre-probe `PREPROBE_READY`. A missing, blocked
or mismatched receipt stopped the operation before it spent a request. Live
dispatch required explicit `--allow-network` and rejected `--ci`, a set
`CI`, `GITHUB_ACTIONS` or `SSLKEYLOGFILE`, and custom callbacks, clocks or
journals.

The runner reserved each request before dispatch in the durable journal for
`p4firstdata-daily-20261205-v1`, resolved through `store.external_path`
outside every Git checkout. Failures, timeouts, interruptions and unknown
outcomes consumed reservations. Both this journal and PR #23's separate
journal remain preserved across repairs and restarts.

Any change to the protected snapshot required fresh full offline validation,
independent review and pre-probe release. The contract covered one repair
cycle across code and documentation. Dispatch granted no code edits. A
second cycle or any R2+ code repair required human approval.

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

The final retry sidecar allowed one attempt per source. A repeated failure
required `permanently_abandoned` and a non-empty `abandoned_root_cause`.
The core brief could proceed after that failure, and the source allowance
closed with the final attempt.

Render the brief deterministically without a model. Its three parts cover
sourced news and upcoming events, indices and available flow or turnover,
and sector context with any gaps disclosed. Resolve the private brief location
through `store.external_path` and keep it and the data stores outside every
Git checkout.

Publish only sanitized outcomes in the
[public observation](evidence/p4firstdata-observation.json). Exclude keys
and other secrets, raw payloads, index levels, changes and returns, article
titles and headlines, URLs, cookies and local filesystem paths.

## Observed outcome (Closed)

The [sanitized observation](evidence/p4firstdata-observation.json) records
`9/9` requests over `official_https`, `status = COMPLETED`, `market_status = PASS`
and `news_status = PASS`. The receipt SHA-256 is
`9abd9dccd640ec384d48cc8013eddf43f2498fcdab1a478c980389fda6b99e5c`.
It records the private brief SHA-256 as
`ddf52f56d69e18ef8a96bdafbf5b9739ad0bb3fd44ffb6c1c9ce63f6c0194713`.

- **A-share indices.** The archive returned `6/6` cells for `000001.SH`,
  `399001.SZ` and `399006.SZ` across `2026-12-03` and `2026-12-04`.
  The receipt records `official_comparison = NOT_COMPARED` at capture.
  The operator later compared all three `2026-12-04` closes with the closes
  published by the official exchanges and confirmed an exact match for each.
  Turnover, sector and constituent attribution, and fund flow remain unintegrated.
- **Primary news.** All `4/4` sources were `live_verified`. Fresh item counts
  were 30 for `cninfo_disclosure`, 15 for `fed_press`, 10 for `hkex_news`
  and 20 for recovered `nvidia_ir`, with 0 out-of-scope NVIDIA items.
- **Macro data.** Recovered `bls_macro` was `macro_data_verified` for `2/2`
  monthly series. `CUUR0000SA0` is the US CPI-U for all urban consumers, all
  items (not seasonally adjusted, 1982–84=100). `CES0000000001` is US total
  nonfarm payrolls (seasonally adjusted, thousands). Both count only as macro data.
- **Abandoned source.** `sec_edgar` was permanently abandoned after
  `http_status_403`. The failure was non-blocking.

The receipt records `product_model_enabled = false`,
`telegram_delivery_enabled = false`, `dated_mvp_runs = 0`,
`zero_secrets_in_receipt = true` and `zero_raw_payloads_in_git = true`.

## Release and MVP boundary

PR #24's [CI workflow](../.github/workflows/governance.yml) runs the full
offline product and governance suites on Ubuntu and Windows at the exact PR
head. Each job runs the historical P4LIVENEWS `check`, `snapshot` and `gate`
regression at `7413f1b` and checks patch whitespace with `git diff --check`.
Both jobs must pass before human merge. Rollback requires a reviewed revert.
The closed request journal remains intact.

The private no-model brief and the operator-local trial review are outside
product acceptance. Paid services, product model calls, Telegram delivery,
scheduled collection, trading, broker operations, VPS operations and automatic
merge remain outside this package. Dated end-to-end live MVP runs remain **0/3**. See
[delivery status](../project-state/DELIVERY_STATUS.md) for live milestone
tracking, current blockers and next steps.
