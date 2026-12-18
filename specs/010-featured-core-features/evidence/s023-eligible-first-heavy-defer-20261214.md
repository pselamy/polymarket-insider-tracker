# S-023 — Eligible-first claim + heavy deferral (2026-12-14)

**Problem (soak11):** enrichment kept pace ~30m then stalled (`41/79` `not_attempted`). Selective heavy walks are slow (p90 ~96s); pending mix after soak was mostly eligible `retry` leftovers plus live `insert_time`.

**Code**
1. `FeaturingEnrichmentRepository.claim_next_pending` — outer-join `trades`, order by `featuring_reason=eligible` first, then trigger rank `insert_time` → `retry` → `classifier_control` → `regime_upgrade`.
2. `count_pending_insert_time` — live lag pressure signal.
3. Hydrate selective heavy deferred while pending `insert_time` ≥ **3** (truncated re-walk and stats escalation both respect this).

**Pins unchanged:** heavy `200/120`, wall `180`, budget `b.v2` — not a blind `b.v3` bump.

**Prove (soak12):** planned 2h **PASS** — eligible `not_attempted=0` (128/128), `skipped_budget=0`, trunc **57%** vs soak9 75%, elig hydrate hit **75%** vs soak9 46%. Full overrun (~2h43m, stopper died): **12** NA in last ~3m only. Receipt: [`soak12-s023-20261214.md`](./soak12-s023-20261214.md).
