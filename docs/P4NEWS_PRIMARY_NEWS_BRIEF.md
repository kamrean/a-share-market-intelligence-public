# P4NEWS Primary News Daily Brief

P4NEWS starts from human-merged PR #20 (`134591e`) and supplies Part 1 of the
existing three-part daily brief with Federal Reserve Board monetary policy news
metadata (`fed_press`, Tier A). The offline parser accepts authored RSS 2.0
bytes and reads titles, scoped HTTPS item URLs and timezone-aware publication
times. Channel extensions such as `atom:link` are supported. Article bodies are
outside the package. See the [frozen contract](../contracts/p4news_primary_news_brief.toml).

## Evidence and publication

`parse_primary_rss` rejects unsafe XML and records rejected items and conflicts
as counts. `PrimaryNewsStore` uses an external SQLite file and keeps the earliest
retrieval for identical observations. Distinct versions at the same URL remain
available for conflict detection across captures. `evaluate_primary_news`
enforces the `as_of` cutoff, uses a 31-day freshness window by default and
blocks publication on conflicting evidence. A passing window with zero fresh
items gets an explicit empty material-news day disclosure.

`render_combined_daily_brief` uses the existing 369 renderer. Part 1 contains
attributed news with publication times and links, or the empty-day disclosure.
Part 2 keeps the three-index evidence and official comparison labels. Part 3
uses the supplied sector notes. `sanitize_news_receipt` exposes gate status,
counts and item digests. Titles, item URLs and XML stay out of the public receipt.

## Offline validation and release

Use authored RSS and 369 fixtures and external temporary SQLite stores. Live
primary-news verification remains 0/1 and dated end-to-end live runs remain 0/3.
Real requests, credential access, model calls, Telegram, scheduled runs, trading
and VPS remain closed. Preserve historical receipts and quota ledgers.

The independent Entry/Prompt Auditor PASS binds the contract. The validated
candidate requires a frozen snapshot, independent read-only review, separate
release checking, exact-head Ubuntu and Windows CI, and human merge. See the
[entry receipt](reviews/p4news-entry.json) and [construction log](CONSTRUCTION_LOG.md).
