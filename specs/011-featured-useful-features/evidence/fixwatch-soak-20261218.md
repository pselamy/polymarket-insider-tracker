# Useful fix-watch soak — final

**Mark:** `2026-12-18T17:35:04Z` → wall `2026-12-18T18:20:04Z`  
**Tree:** `9d03a5d` / start note `d45869c`  
**Machine census:** [`fixwatch-soak-census-20261218.json`](./fixwatch-soak-census-20261218.json)  
**Start:** [`fixwatch-soak-start-20261218.md`](./fixwatch-soak-start-20261218.md)

Stopper SIGTERM at wall. Tracker needed a follow-up kill (process lingered; health already down). Dry-run featuring-audit.

## Cohort

| Metric | Value |
| --- | ---: |
| `trade_features` rows post-mark | **270** (135 live + 135 FE) |
| Sibling `payload.useful` | **270/270** (0 nested under core) |
| `insert_time` completed | **133** |
| `hydrate_upgrade` completed | **46** |

## Watch results (the two fixes)

| Watch | Result |
| --- | --- |
| `share_of_side_volume` ∈ (0, 1] | **PASS** — FE `ok` **135/135**; **0** `>1`; min ~0.0013; max ~0.999 (no exact `1.0` first-print this wall) |
| FE after `hydrate_upgrade` / hit | **PASS** — trade `hit` FE **68/68** Useful `lifetime_is_first_trade=ok`; **0** stale `gated_hydrate` |

### Note — trade column lag vs wallet

**15** FE rows: trade `wallet_hydrate_status=partial` but latest wallet `hit` and Useful lifetime `ok`. Useful reads the wallet dim; FE rematerialize did its job. Trade arm stamp can lag the wallet hit — observe-only, not a share/FE-rewrite regression.

Partial+partial remains honestly `gated_hydrate` (**51**).

## Verdict

Both max-fill deep-dive fixes verified on live featuring-audit. Ready to treat share bounds + FE rematerialize-on-upgrade as closed for this soak.
