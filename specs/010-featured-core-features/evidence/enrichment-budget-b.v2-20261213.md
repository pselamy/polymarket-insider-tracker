# T047 / CV-011 — Enrichment budget bump `b.v1` → `b.v2` (2026-12-13)

**Scope:** featuring-audit scratch only (`.env.featuring-audit`). Not a production default change.

## Pin change

| Setting | Prior (soak7 / early soak8) | Now (`b.v2`) |
| --- | ---: | ---: |
| `ARCHIVE_ENRICHMENT_BUDGET_VERSION` | `b.v1` | **`b.v2`** |
| `ARCHIVE_ENRICHMENT_HYDRATE_PAGES` | 25 | **50** |
| `ARCHIVE_ENRICHMENT_HYDRATE_SECONDS` | 15 | **45** |
| `ARCHIVE_ENRICHMENT_WALL_SECONDS` | 60 | **120** |
| `ARCHIVE_ENRICHMENT_RPC_CAP` | 24 | 24 (unchanged) |

## Why

Soak7 / soak8 still show high hydrate `partial` with `truncated=true` on heavy wallets. Page+time caps bind before the closed-positions walk finishes, so lifetime fields stay incomplete. Doubling pages and tripling hydrate seconds (with a matching wall) is the versioned CV-011 lever.

## Pass criterion (next soak)

- ↓ share of hydrate `partial` with `payload.truncated=true` at comparable wallet mix
- ↑ `lifetime_*` fill on `fully_enriched` / `b.v14`
- No rise in `skipped_budget` driven by wall/RPC (S-023 watch)
- New rows stamp `enrichment_budget_version=b.v2`

## Pre-soak drain sample (2026-12-13)

`--refresh-upgradeable-arms --process-limit 150` under `b.v2`: **112 hit / 38 partial** (still some truncated heavies). Rebuild fill [`core-field-fill-presoak-bv2-drain-20261213T215542Z.json`](./core-field-fill-presoak-bv2-drain-20261213T215542Z.json).

## Soak9 outcome (2026-12-13)

| Metric | soak7 (25/15s) | soak9 (`b.v2` 50/45s) |
| --- | ---: | ---: |
| Hydrate hit share (eligible FE) | 36% | **45%** |
| New wallet dims truncated partial | — | **684** / 911 |
| Lifetime fill | 36% | **45%** |
| FE rows stamped `enrichment_budget_version=b.v2` | — | **100%** |
| S-023 first 2h | 100% | **100%**; overrun left **27** not_attempted |

**Disposition:** `b.v2` is a real but incomplete lever. Do **not** auto-bump to `b.v3` without a plan for enrichment capacity; truncated heavy tail remains the binding constraint. Details: [`soak9-critical-analysis-20261213.md`](./soak9-critical-analysis-20261213.md).
