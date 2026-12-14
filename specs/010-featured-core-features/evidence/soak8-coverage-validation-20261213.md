# Soak8 coverage validation (2026-12-13)

**Type:** Post-fix validation (re-enrich + Core rebuild + short live soak), not a full 2h soak7-class window.  
**Mark:** `2026-12-13T18:10:29Z` (`/tmp/soak8_mark.txt`)  
**Tracker:** `.env.featuring-audit` dry-run `:8089` → `/tmp/soak8_tracker.log`

## Steps executed

| Step | Command / artifact | Result |
| --- | --- | --- |
| 1 Re-enrich | `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms --one-per-wallet --limit 500 --process-limit 200` → [`/tmp/requeue_upgradeable_20261213.log`](/tmp/requeue_upgradeable_20261213.log) | **requeued=82**, **processed=200**, `EXIT=0` |
| 2 Rematerialize | `core_rebuild_fully_enriched.py --expect-feature-version b.v14 --limit 5000` | **rebuilt=732** at `b.v14` (delete + re-insert `fully_enriched`; `live_as_of` untouched) |
| 3 Fill receipt | [`core-field-fill-post-rebuild-20261213-20261213T181029Z.json`](./core-field-fill-post-rebuild-20261213-20261213T181029Z.json) n=734; recompute [`core-field-recompute-20261213T181050Z.json`](./core-field-recompute-20261213T181050Z.json) **200/0** | See deltas vs baseline below |
| 4 Soak | Tracker started after mark (ingest + enrichment on scratch) | Monitor with [`soak8-next-run-monitor-20261213.md`](./soak8-next-run-monitor-20261213.md) after window ends |

**Baseline for comparison:** [`core-field-fill-20261213T172202Z.json`](./core-field-fill-20261213T172202Z.json) (pre-pass).

## Fill deltas (stored `fully_enriched` / `b.v14`)

| Field | Baseline fill% | Post-rebuild fill% |
| --- | ---: | ---: |
| `lifetime_trades` | 38.0 | **46.6** |
| `lifetime_is_first_trade` | 24.6 | **41.1** |
| `lifetime_is_first_trade` ok_null | 64 | **40** |
| `first_funder` | 7.9 | 2.6 |
| `price_before_24h` | 1.9 | 1.6 |

## Must-pass monitor (scratch SQL post-rebuild)

| Check | Target | Observed |
| --- | --- | ---: |
| **S-027** hydrate `hit` + `lifetime_is_first_trade` null + `ok` | **0** | **40** |
| **S-028** protocol `first_funder` on FE Core | **0** | **18** |

**Interpretation:** Reuse guards are live in code, but only **82** wallets matched `--refresh-upgradeable-arms` this pass; stored Core still reflects many legs whose proxy was not drained/rebuilt yet. **Follow-up:** repeat requeue/drain until upgradeable candidates=0, then rebuild + fill receipt; protocol rows may also need funding re-scan on dims before rebuild clears S-028.

## Pass 2 (completed)

- Drain: **processed=200**; rebuild **914** `fully_enriched` rows.
- Fill: [`core-field-fill-pass2-20261213-20261213T184307Z.json`](./core-field-fill-pass2-20261213-20261213T184307Z.json) n=915.
- `lifetime_trades` 38.0 → 46.6 → **49.3%**; `lifetime_is_first_trade` 24.6 → 41.1 → **45.6%**; ok_null 64 → 40 → **34**.
- SQL after pass 2: S-027 **34**, S-028 **16**. Upgradeable-arm dry-run still hits the 500 cap — more wallets remain.

## 2026-12-13 afternoon follow-up

- **Root cause of leftover S-027:** **323** latest `wallets` still `hit`+null first-trade; **821** truncated partials starved the unordered 500-cap requeue. Selector now **prioritizes S-027 then S-028**. Sibling trade arm statuses sync from latest dim after each drain item.
- **Priority drain in flight:** `--limit 400 --process-limit 350` (`/tmp/requeue_priority_s027_20261213.log`); requeued **261** (hit-null + protocol first). Rebuild + fill after it finishes.
- **T046 (corrected):** nested Gamma `events[0].seriesSlug` present; warm missed it. In-place backfill **17954** market rows + Core rebuild.
- **T047:** enrichment budget **`b.v2`** (pages 50 / 45s / wall 120) on `.env.featuring-audit`.
- **Core honesty:** bind refuses trade-hit/dim≠hit and hit+null first-trade; protocol funder payloads omitted at Core bind; lifetime null under hydrate `hit` no longer stamps `ok`. Post-rebuild: **S-027=0**, **S-028=0**.
- **Pre-soak fill (series + honesty):** [`core-field-fill-presoak-20261213-20261213T212413Z.json`](./core-field-fill-presoak-20261213-20261213T212413Z.json) — series **91%**, `category_concentration` **56.7%**, lifetime ok_null **0**, S-027/S-028 **0**.
- **Pre-soak `b.v2` drain:** processed **150** (112 hit / 38 partial) → rebuild fill [`core-field-fill-presoak-bv2-drain-20261213T215542Z.json`](./core-field-fill-presoak-bv2-drain-20261213T215542Z.json); S-027/S-028 still **0**.
- **Soak8 original window invalid:** tracker was **not** on `:8089`; only **36** trades after `18:10:29Z`, **0** eligible. Restarted **soak8b** mark `2026-12-13T20:12:26Z`, health `:8089`, log `/tmp/soak8b_tracker.log`.

## Tooling added

- [`scripts/core_rebuild_fully_enriched.py`](../../../scripts/core_rebuild_fully_enriched.py) — scratch rebuild when insert-only contract blocks in-place Core updates.
- [`scripts/backfill_series_slug_from_raw.py`](../../../scripts/backfill_series_slug_from_raw.py) — in-place (default) or `--append` `series_slug` from nested Gamma raw.