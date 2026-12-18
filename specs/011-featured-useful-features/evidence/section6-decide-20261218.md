# §6 Useful decide — 2026-12-18

**Context:** Ops soak showed `similar_size_*`, `exact_size_*`, and `cross_market_same_event` as **null stubs** with `gated_funding_cluster` on every row. That is fail-closed, but it overstates the blocker.

## What Data.md actually requires

| Field family | Data.md (§) | Real dependency |
| --- | --- | --- |
| `similar_size_count_{5m,24h,72h}` | §6 sync entry | Admitted tape: side-filter → fingerprint; ±10% notional |
| `exact_size_count_{5m,24h,72h}` | §6 sync entry | Same; equality on **quantized** notional |
| `cross_market_same_event` | §6 sync entry | Event sibling map; same wallet **and/or** cluster |
| `co_trading_score`, `wallet_self_cluster_share` | §6 / §4 | Funding cluster / archive windows — **true** funding gate |
| `same_owner_signer`, `first_funding_token` | §6 / §4 | Identity / exact funding — gates already correct |
| `counterparty_wallets` | tape + §6 | Persist early; status follows funding gate (fixed) |

US6 / the matrix currently park size counts under `useful_funding_cluster` + `gated_funding_cluster`. That conflates **tape clone counts** with **funding-cluster edges**. Spec FR-001a allows funding gates for cluster prerequisites — not as a stand-in for “formula not written.”

## Options

| Path | Action | G-053 impact |
| --- | --- | --- |
| **A — Split (recommended)** | Implement size counts as tape `ready` producers (like market counts). Wallet-scoped `cross_market_same_event` when sibling map exists (`ready` / honest Partial). Keep `co_trading_score` / `wallet_self_cluster_share` gated (persist-under-gate later optional). Fix matrix producer + readiness. | Unblocks honest close for tape §6; cluster scores stay locked gates |
| **B — Stage `not_ready`** | Mark size/cross stubs `not_ready` until written | Honest about stubs, but **fails** current close-bar inventory test; delays G-053 |
| **C — Leave gated stubs** | Keep null + `gated_funding_cluster` forever | Dishonest — pretends funding miss is why counts are empty |

## Decision (proposed lock)

**Path A.**

1. Reclassify `similar_size_*` / `exact_size_*` → tape producer, readiness **`ready`**.
2. Implement counts from admitted priors already loaded in `useful_snapshot_build` (side + FP-once + windows).
3. `cross_market_same_event`: wallet-same-direction on event siblings when map available; else Partial status — **do not** require funding cluster for the wallet half.
4. Leave `co_trading_score` / `wallet_self_cluster_share` as gated stubs (or later persist-under-gate like wash/λ) until exact-funding cohorts justify the work.
5. Next soak watches size-count fill + status (see [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md)).

**Out of scope for this decide:** inventing cluster edges without exact funding; closing G-053; Optional promotion.

## Status

**Path A locked** (owner confirm 2026-12-18). Similar band **±10%** (Data.md). Exact = quantized notional `$0.01`.

**Implemented** in `useful_sync_entry.py` + matrix reclass; cluster scores (`co_trading_score`, `wallet_self_cluster_share`) remain gated stubs.
