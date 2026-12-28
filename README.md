# A-Share Market Intelligence

A personal, local, read-only Chinese A-share post-market intelligence and research
system built in Python 3.12 with SQLite. It does not integrate with any broker,
does not place orders or manage portfolios, does not provide public/paid
investment advisory services, and does not promise investment returns.

## Current Stage & North Star (V4)

- **Active Blueprint**: [BLUEPRINT_V4.md](BLUEPRINT_V4.md) (`v4.0`, Frozen at Stage 0)
- **Active Charter**: [AGENTS.md](AGENTS.md)
- **Dynamic Delivery Status & Probe Evidence**: [project-state/DELIVERY_STATUS.md](project-state/DELIVERY_STATUS.md)
- **Frozen V4 Contract**: [contracts/v4_contract.toml](contracts/v4_contract.toml)

V4 shifts the engineering focus from expanding components to **proving real daily
user usefulness** — delivering a high-signal post-market intelligence product
that consistently outperforms the strongest available **`ChatGPT Scheduled Tasks`**
configuration in paired blind evaluations across four soul principles:

1. **Delta (信息增量)**: What is known today that was not known yesterday?
2. **Expectation & Hypothesis Gap (预期差与假设偏差)**: Where did actual facts diverge from verified expectations or frozen hypotheses?
3. **Falsification & Correction (证伪与纠偏)**: What evidence invalidates prior judgments, and why were they wrong?
4. **Verifiable Scenarios (可验证推演)**: What observable event next confirms or invalidates today's judgment?

### Key V4 Architecture Decisions

- **Two-Layer Decoupling (Effective from V4-S0)**:
  - **Layer 1 (`intelligence_core`)**: Standalone research intelligence core owning `ResearchSnapshot`, 8-type Delta detection, 7-field `ResearchClaim`, 31-sector multi-horizon rotation & 4-state hysteresis, 3 Wave-0 anomaly divergences, 6D event model (`C/T/A/N/P/B`, hard time buckets `T+1 / 3D / 7D` and `>7D` long-term calendar, intra-bucket `3A + 3N + 2P + B`), 7-field industry cards, automated 4-state judgment verification ledger, personal watchlist (`semiconductor`, `robotics`, `power_energy`), and three-layer same-snapshot reading delivery.
  - **Layer 2 (`personal_directional_extension`)**: Optional, disabled by default (`extension_default_enabled = false`), one-way read-only consumer retaining personal-only sector `L1–L5` signals and Observe-Only constituent leader watchlists. First-round blind testing evaluates Layer 1 only.
- **Three-Layer Same-Snapshot Reading & Five-Defense Guard**: Replaces absolute zero-source with Quick Summary (`<= 60s`, zero URLs/IDs), Standard Brief (`3–5 min`, 7 on-demand modules without raw index/ranking tables), and Verification Appendix (on-demand lawful citations, timestamps, methodology, and counterarguments) rendered from one frozen snapshot under `v4_brief_guard`.
- **Conditional Wave Execution with Real Stop-Loss**:
  - **V4-S0**: Freeze `BLUEPRINT_V4.md`, contracts, documentation alignment, and read-only Tushare/CNINFO/SQLite capacity probes.
  - **Wave 0 (`~7` person-days, zero new crawlers)**: Minimal verifiable core reusing existing data, followed by an **8-trading-day screening blind test** (win `>= 5` days, `>= 3` unique verifiable delta days, `0` major fact errors to continue; `<= 3` wins triggers hard stop) and **20-trading-day product validation** (`>= 15%` relative utility lift vs `ChatGPT Scheduled Tasks`).
  - **Wave 1 & Wave 2**: Strictly conditional expansions driven by real blind-test failure and missed-event evidence (half-year full-A equity shards, domestic ministry policies, paginated CNINFO, dual-layer financials, 4-quadrant virtual tracking, and cross-week weekend reports).

## Version Baselines & Historical Archives

| Version | Baseline | Final Status | Notes |
|---|---|---|---|
| **V1 MVP** | PR #29 (`2274cf8`) | `USER_ACCEPTED` | Core evidence store, primary news capture, first DeepSeek private daily brief ([BLUEPRINT.md](BLUEPRINT.md)). |
| **V2** | PR #39 (`be968e3`) | `USER_ACCEPTED` | 31 SW L1 sectors, 14 formulas, dual-LLM review, 3 consecutive formal live sessions ([BLUEPRINT_V2.md](BLUEPRINT_V2.md)). |
| **V3 / V3.1** | PR #47 (`9036f76`) | `FROZEN_AT_V3_1` | Complete S0–S6 + V3.1 offline/CI foundation (dual-OS CI Run `52115204064` green, 1,439 product + 328 governance tests, 1/1 controlled M3 drill, `2026-12-23` live replay). Original 5-day formal V3 window recorded as `SKIPPED_BY_USER` per 2026-12-28 user decision ([BLUEPRINT_V3.md](BLUEPRINT_V3.md)). |
| **V4** | In progress (starting from `9036f76`) | `V4-S0` (`OFFLINE_VERIFIED`, pending merge) | Two-layer intelligence core, three-layer reading, Wave 0 blind benchmark vs `ChatGPT Scheduled Tasks` ([BLUEPRINT_V4.md](BLUEPRINT_V4.md)). |

External historical databases (`v1` files, `v2/`, `v3/`) remain strictly read-only
and untouched; V4 writes exclusively to isolated `v4/`.

## Offline Verification Commands

All automated checks and CI runs execute completely offline (`CI=true`, zero
network access, zero API keys required):

```powershell
# Validate V4, V3, and V2 frozen static contracts
python -B -m market_intelligence.v4_contracts validate --json
python -B -m market_intelligence.v3_contracts validate --json
python -B -c "import json; from market_intelligence.v2_contracts import validate_v2_contracts; print(json.dumps(validate_v2_contracts(), ensure_ascii=False, sort_keys=True))"

# Run offline product and governance suites
python -B -m unittest discover -s tests/product -p test_*.py
python -B -m unittest discover -s tests/governance -p test_*.py

# Run preserved V1 offline demo and preflight smoke tests
python -B -m market_intelligence.mvp demo --json
python -B -m market_intelligence.mvp_core preflight
```

Real network collection and DeepSeek model calls are strictly opt-in via
non-CI `--allow-network`, pinned TLS, explicit source license checks, and
upfront budget reservations.

## Historical V1 / P0–P4 Documentation Index

All historical P0–P4 contracts, sanitized observations, merge receipts, and
design records remain preserved read-only in `contracts/`, `docs/`,
`docs/evidence/`, `docs/reviews/`, and `project-state/state.json`. Those closed
archives grant no V4 runtime authority or network allowances.
