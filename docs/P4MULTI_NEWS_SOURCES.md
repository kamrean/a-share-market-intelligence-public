# P4MULTI Multi-Source Primary News Matrix

P4MULTI starts from human-merged PR #21 (`134db7f`) and extends the offline
Part 1 primary news pipeline from a single Federal Reserve RSS feed to a
six-source free no-key registry while leaving `primary_news_brief.py` unchanged.
See the [frozen contract](../contracts/p4multi_news_sources.toml).

## Six-source free no-key registry

- **A-share legal disclosure (`a_share_disclosure`)**: `cninfo_disclosure`
  (CNINFO JSON `announcements[]`, 13-digit ms timestamp converted to UTC,
  `<em>` highlight stripped with other HTML rejected, static PDF metadata URL
  under `https://static.cninfo.com.cn/`).
- **HKEX / Stock Connect (`hk_connect`)**: `hkex_news` (HKEX News Releases and
  Regulatory Announcements RSS 2.0, allowlisted `sc_lang=en` / `sc_lang=zh-HK`).
- **External macro & monetary (`macro`)**: `fed_press` (Federal Reserve monetary
  policy RSS 2.0) and `bls_macro` (BLS CPI / Employment Situation RSS 2.0).
- **Overseas tech / AI / semiconductors (`us_tech`)**: `nvidia_ir` (NVIDIA
  Newsroom / IR RSS 2.0) and `sec_edgar` (SEC EDGAR `submissions/CIK*.json`
  columnar JSON filtered to `8-K`, `10-Q`, `10-K`, `6-K`, `20-F`).

Metadata, titles, timestamps and canonical links only; no article body or PDF
download is performed.

## Operator per-source circuit breaker

For future live onboarding, `per_source_max_attempts = 3` allows at most three
failed onboarding attempts in total for each live news source, including the
initial attempt. If a source still cannot connect reliably after three failed
attempts, abandon that source, disclose the resulting gap in coverage, and
continue with the remaining passing sources.

## Evidence, degradation and publication

`MultiSourceNewsStore` stores items in an external SQLite database via
`store.external_path`, keeping earliest `retrieved_utc` atomically and storing
`(source_id, url_digest, run_mode, confirmed)` taint/conflict digests
separately. `evaluate_multi_source_news` hard-blocks (`BLOCK`) on any conflict
across any source, permits `PASS` with explicit `degraded_sources` disclosure
when at least one source passes without conflict (unless a `required_sources`
entry fails), and requires a fresh qualifying zero-rejection diagnostic before
disclosing `empty_day=True`.

`render_multi_source_daily_brief` composes grouped Part 1 news with the existing
369 market and sector brief. `sanitize_multi_news_receipt` omits all titles,
URLs and raw payloads and keeps `live_verified=False`.

## Offline validation and release

Zero real HTTP requests, API keys, model calls, Telegram delivery, scheduled
runs, trading or VPS operations are authorized. Live primary-news verification
remains 0/1 and dated end-to-end live MVP runs remain 0/3. See the
[entry receipt](reviews/p4multi-entry.json) and [construction log](CONSTRUCTION_LOG.md).
