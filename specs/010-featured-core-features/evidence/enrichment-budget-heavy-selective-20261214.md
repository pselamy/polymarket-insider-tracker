# T047 follow-up — Selective heavy hydrate budget (2026-12-14)

**Root cause (soak9):** All truncated new dims were **trades-walk bound** (`trade_count` min 7027, p50 49000 under `b.v2` 50 pages). Closed-position deferral does **not** address this population. Blind `b.v3` page bump for every wallet was rejected (queue capacity).

**Fix:** Selective heavier caps only when needed:

| Setting | Standard (`b.v2`) | Heavy (featuring-audit) |
| --- | ---: | ---: |
| `ARCHIVE_ENRICHMENT_HYDRATE_PAGES` | 50 | 50 |
| `ARCHIVE_ENRICHMENT_HYDRATE_PAGES_HEAVY` | 0 (off) | **200** |
| `ARCHIVE_ENRICHMENT_HYDRATE_SECONDS` | 45 | 45 |
| `ARCHIVE_ENRICHMENT_HYDRATE_SECONDS_HEAVY` | 0 (off) | **120** |
| `ARCHIVE_ENRICHMENT_WALL_SECONDS` | 120 | **180** (room for heavy hydrate last) |

**Triggers**
1. **Prior truncated dim** (S-029 re-walk): start on heavy page/time ledger caps.
2. **First walk**: after user-stats, if `trades` > standard trade-page capacity, escalate to heavy page cap.

**Not changed:** enrichment_budget_version remains **`b.v2`** (additive selective settings, not a blanket pin bump).

## Pass criterion (soak11 ~45m)

| Check | Result |
| --- | --- |
| ↓ trunc share vs soak9 75% | **PASS** — **41.8%** (23/55) |
| ↑ new-dim hit vs soak9 24% | **PASS** — **58.2%** (32/55) |
| ↑ elig hydrate hit vs soak9 46% | **PASS** — **84.2%** (32/38) |
| `skipped_budget` | **PASS** — 0 |
| S-023 not sharply worse | **FAIL** — 41/79 `not_attempted` after ~30m (heavy walk lag) |

Receipt: [`soak11-heavy-20261214.md`](./soak11-heavy-20261214.md). Remaining trunc p50 `trade_count`=199k (beyond heavy 200 pages).
