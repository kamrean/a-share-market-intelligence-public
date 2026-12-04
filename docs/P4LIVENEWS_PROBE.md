# P4LIVENEWS Six-Source Live Primary News Probe

P4LIVENEWS is a Tier-D package on `stage6-live-news-probe`, starting from
human-merged P4MULTI PR #22 (`ae53521`). It permits a bounded, read-only
onboarding probe for the six official sources in the P4MULTI registry. See
the [frozen contract](../contracts/p4livenews_probe.toml).

## Sources and transport

All six sources are free and require neither registration nor an API key.
Only the listed HTTPS hosts and read-only requests are in scope.

| Source | Allowlisted HTTPS host | Request |
| --- | --- | --- |
| Federal Reserve (`fed_press`) | `www.federalreserve.gov` | GET `/feeds/press_all.xml`, `/feeds/press_monetary.xml`, `/feeds/press_bcreg.xml` RSS |
| Bureau of Labor Statistics (`bls_macro`) | `www.bls.gov` | GET `/feed/cpi.rss`, `/feed/empsit.rss`, `/feed/bls_latest.rss` RSS |
| Hong Kong Exchanges and Clearing (`hkex_news`) | `www.hkex.com.hk` | GET `/Services/RSS-Feeds/News-Releases`, `/Services/RSS-Feeds/regulatory-announcements`, `/Services/RSS-Feeds/market-communications` RSS (`sc_lang=en` / `sc_lang=zh-HK`) |
| NVIDIA (`nvidia_ir`) | `nvidianews.nvidia.com`, `investor.nvidia.com` | GET `/releases.xml`, `/rss.xml`, `/rss/news-releases.xml` RSS |
| SEC EDGAR (`sec_edgar`) | `data.sec.gov` | GET `/submissions/CIK0001045810.json`, `CIK0000320193.json`, `CIK0000789019.json`, `CIK0001046179.json` submissions JSON |
| CNINFO (`cninfo_disclosure`) | `www.cninfo.com.cn` | POST `/new/hisAnnouncement/query` (`szse` / `sse` read-only announcement JSON query) |

The fetcher follows zero redirects and caps both the fetched body and its
decompressed output at 2 MiB (2,097,152 bytes). Payloads stay in RAM. For SEC
submissions, the fetcher selects a bounded window of recent filings in RAM,
keeping the fields for each filing aligned across columns. The immutable
[P4MULTI parsers and evidence gate](../market_intelligence/multi_source_news.py)
evaluate that projection and the RSS and CNINFO inputs. Article links and PDF
attachments are never fetched.

## Operator per-source circuit breaker

`per_source_max_attempts = 5` includes the initial attempt. The global cap is
30 requests. Each source follows the pre-approved strategies in their listed
order in the [bounded fetcher](../market_intelligence/multi_source_fetch.py).
Probe a source until it verifies or exhausts its five attempts, then continue
with the remaining sources.

After the pre-probe checks pass, reserve each attempt on disk before dispatch.
Resolve the durable per-operation attempt journal through `store.external_path`
outside every Git checkout. Failed, timed-out, interrupted and unknown attempts
all consume their reservations. Reuse the same journal across retries, repairs
and restarts. Never reset, delete or replace it to replenish the budget.

## Pre-probe approval and dispatch

Before implementation, the independent Entry/Prompt Auditor must record
`PASS` for the digest of the three frozen planning files in the
[entry receipt](reviews/p4livenews-entry.json).

Before reserving **each attempt**, `observe` must verify the original PR #22
base HEAD on `stage6-live-news-probe` and match the entry `PASS` to the frozen
planning digest. For the exact staged snapshot it must also verify full offline
validation `PASS`, independent read-only Reviewer `PASS` and a separate
Pre-Probe Release Checker verdict of `PREPROBE_READY`. A missing or mismatched
approval stops the probe before it spends an attempt. Dispatch requires
explicit `--allow-network` outside CI.

A changed snapshot requires fresh full offline validation, independent review
and pre-probe release before the next attempt. The package-wide
`repair_limit = 1` covers code and documentation together. Probe attempts grant
no code edits. A further repair cycle or any R2+ repair needs prior human
authorization.

## Sanitized evidence and final release

The [sanitized observation receipt](evidence/p4livenews-observation.json) is
the canonical record for all six sources. Record each attempt's outcome and
`failure_reason` and each source's terminal status. Use `live_verified` for a
verified source. Use `abandoned_after_5_attempts` after five failed attempts.
For each abandoned source, disclose all five failure reasons and a non-empty
`abandoned_root_cause` explaining why those attempts repeatedly failed.

Keep raw XML, HTML and JSON payloads, article titles, article URLs, cookies,
credential-bearing headers, raw exception dumps and local filesystem paths
out of Git. Only recorded `live_verified` outcomes can advance primary-news
verification. A-share three-index live coverage stays 0/3 and dated end-to-end
live MVP runs stay 0/3. API keys, secret access, paid services, model calls,
Telegram, scheduling, trading and VPS operations remain closed.

Once all six terminal outcomes are recorded, an independent final Release
Checker with a distinct agent ID must return `LOCAL_READY_FOR_PR`. The
offline `gate --ci` and exact-head Ubuntu and Windows offline CI must pass
before human merge.
