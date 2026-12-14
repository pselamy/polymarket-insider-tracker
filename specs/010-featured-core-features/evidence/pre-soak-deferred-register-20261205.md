# Pre-soak deferred register (2026-12-05)

**Purpose:** Explicit list of soak5 leftover issues **not** shipping before the next featuring-audit run.  
**Companion:** next-run **monitor** checklist in [`core-field-validation-audit.md`](./core-field-validation-audit.md) (§A–§G) and smell register [`soak-core-smell-test-followups-20261204.md`](./soak-core-smell-test-followups-20261204.md).

**Rule:** Observe these on the next soak; do not treat unchanged rates as soak failure unless honesty/wiring regresses.

---

## Pre-run readiness (the three gates — done)

| # | Gate | Status |
| --- | --- | --- |
| 1 | `.env.featuring-audit` pins: `ARCHIVE_FEATURE_VERSION=b.v13`, `ARCHIVE_FEATURING_CONFIG_VERSION=b.v2`, `ARCHIVE_FEATURING_NOTIONAL_CUTOFF_USDC=3000`, `ARCHIVE_ENRICHMENT_HYDRATE_PAGES=25`, `ARCHIVE_ENRICHMENT_RPC_CAP=24` | **Done** (verified 2026-12-05) |
| 2 | Next-run checklist logged (incl. **S-016 / §G** `fully_enriched` after-arms must-pass) | **Done** |
| 3 | Issues #2+ from soak leftover list treated as **observe / deferred**, not code blockers for this soak | **Done** (this file) |

Unset any shell-exported `ARCHIVE_*` overrides before `uv run --env-file .env.featuring-audit …`.

---

## Deferred from soak leftover #2+ (do not implement before this soak)

### D-001 — True funding hit rate (empty lookback)

- **Smell:** Most ≥$5k non-hits are `inbound_count=0` in ~80k-block Transfer lookback ([miss-mix receipt](./funding-hit-rate-miss-mix-20261205T153140Z.json)).
- **Not this soak:** archive-capable RPC + longer `max_lookback_blocks`; broader funding routes; delayed re-enrich for young wallets.
- **This soak:** monitor only — RPC=24 may cut `truncated`/`partial`; miss/`inbound_count=0` expected to stay high (§C).

### D-002 — Cluster / exact funding unlock (A-014 creation)

- **Smell:** `first_funding_exact` never true; `exactness_reason` dominated by `missing_wallet_created_at`; cluster fields correctly null.
- **Not this soak:** wallet creation / Dune writer to populate `wallet_created_at` (and owner/type); genesis rematerialize; matrix ready-flip for cluster / `funded_by_prior_winner`.
- **Pointers:** [`deferred-funding-identity-honesty-followup.md`](./deferred-funding-identity-honesty-followup.md); 007 backlog A-014.
- **This soak:** count `first_funding_exact=true` (expect ~0); do not fake-pass cluster fill (§E).

### D-003 — Funding-miss backfill drain that actually rematerializes targets

- **Smell:** `requeue_funding_cluster_backfill.py` requeued miss rows, but process drain was consumed by higher-priority work; candidates left `not_attempted` without cluster conversion.
- **Not this soak:** retry-only / observation-scoped drain, or priority tweak so miss backfill completes.
- **This soak:** optional; live new enrichment under current knobs is the primary proof.

### D-004 — `funding_to_notional_ratio` extremes

- **Smell:** soak5 recompute had 5 rows with ratio &gt; 100 (max ~1.63e8) from dust last deposits.
- **Not this soak:** versioned contract (min deposit floor / largest-inbound-in-window alt per Data.md); no silent clamp.
- **This soak:** note if present; do not fail soak on dust inflation alone.

### D-005 — Sparse field fill (expected / validate later)

- **Items:** `price_before_24h` still sparse after 48h lookback; hydrate `partial` after pages=25; funding `partial` after RPC=24.
- **Not this soak:** further lookback/producer changes unless rates stay extreme *and* budgets are proven non-binding.
- **This soak:** monitor §B / §C / §F.2; hydrate/RPC knobs already raised.

### D-006 — Deferred population scope (honesty already closed)

| Field / path | Honesty now | Population |
| --- | --- | --- |
| `owner_address` / `wallet_type` / `wallet_created_at` | `identity_not_produced` | Deferred (creation/Dune) |
| `funding_route` | `funding_route_not_produced` | Deferred (V4 freeze) |
| Cluster / fanout / `funded_by_prior_winner` ready flip | `exact_funding_required` / arm reasons | Blocked on D-002 |

---

## After this soak — pick next build (not both blindly)

1. **If cluster is the priority:** D-002 creation/`wallet_created_at` (A-014).  
2. **If hit rate is the priority:** D-001 archive RPC + longer lookback (and/or D-003 targeted drain).  
3. **Ratio hygiene:** D-004 only after a versioned Data.md/contract decision.
