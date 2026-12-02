# P4IDX 369 Three-Index Daily Brief Evidence Check

P4IDX joins the existing 369 archive parser to an offline market gate and a
three-part `daily_brief`. The market window consists of two consecutive
completed exchange sessions for Shanghai Composite (`000001.SH`), Shenzhen
Component (`399001.SZ`) and ChiNext (`399006.SZ`).

## Evidence and publication

Validated archive closes use the same `IndexDailyBar` schema across run modes.
The private projection stores normalized decimal closes and provenance in
an SQLite file outside Git checkouts. Identical observations deduplicate.
Differing closes for the same benchmark and session remain available for
conflict detection.

The market gate marks each benchmark `obtained`, `missing` or `conflicting`.
All six required cells must be obtained for the Publication Guard to allow
rendering. The local brief presents sourced news and events, then indices and
available flow context, then sector hypotheses and their counterarguments and
invalidation conditions. Index lines show session dates, closes, point and
percentage changes, and the official comparison label. `NOT_COMPARED` means
the archive evidence has no official publisher comparison. KOSPI and SP500
are degraded optional context. Flow stays unavailable with a null value.

The Git-safe receipt records sessions, coverage counts, gate outcomes and
reasons, optional and flow availability, and comparison labels. Close levels
and changes belong to the private projection.

## Offline validation

Use authored fixtures and external temporary SQLite files to validate obtained,
missing and conflicting windows. The December 1 operator closeout preserves
the historical 6/6 provider archive outcome and 0/6 official comparisons.
The dated end-to-end live research tally remains 0/3. Source requests, key
reads, model calls, Telegram, scheduling, trading and VPS remain closed.
See the [construction log](CONSTRUCTION_LOG.md) and the
[frozen contract](../contracts/p4idx_369_brief_evidence.toml).

After local validation, the staged snapshot requires independent review,
separate release checking, exact-head Ubuntu and Windows CI, and human merge.
