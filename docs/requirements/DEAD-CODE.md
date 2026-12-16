# Dead-code candidates C1-C4

Audited against `origin/main` at `49f8770` on 2026-12-10. Nothing is deleted in this change; a
follow-up pull request deletes what this document clears.

Status: C1-C3 were deleted by pull request #255 (merged 2026-12-10, be89ffb). C4 is kept (not dead).

## Source of the list

The four items are C1-C4 from section 5.2 ("Candidates to Cut") of the owner's core-versus-cut
inventory, `requirements-polymarket-insider-tracker.md` (audit date 2026-12-03), which issue #251
(`PIT-DEC-001`) links as the canonical requirements inventory. That file lives in the owner's
coordination notes, not in this repository; the C1-C4 titles below are quoted from it.

## Method

For each item:

1. Search `src/`, `scripts/` and `alembic/` for every import of the item's modules and names.
   "Runtime caller" means a path reachable from `python -m polymarket_insider_tracker`
   (`__main__.py` → `pipeline.py` → `pipeline_components.py:build_components`).
2. Check every [README promise](README-PROMISES.md) (RP) and [exposed surface](EXPOSED-API.md) (EA)
   the item could serve.
3. List what else references it (tests, gates, docs), because the deleting PR has to update those.

Vulture at default confidence (`vulture src tests scripts alembic conftest.py`, exit 0, no output)
does not report any of these items: each is imported by a package `__init__.py` re-export and by its
own tests, which vulture counts as use.

## Results

| ID | Item | Runtime caller | Serves an RP or EA item? | Verdict |
|---|---|---|---|---|
| C1 | Experimental `SniperDetector` (`detector/sniper.py`, 475 lines), its signal `SniperClusterSignal` (`detector/models.py`), the `scikit-learn` and `numpy` dependencies, and `typings/sklearn/` | none. Imported only by `detector/__init__.py` (re-export). `numpy` and `sklearn` are imported nowhere else in `src/`. | No functional item. RP-46 only discloses that it is "not wired into the live pipeline or scorer". EA-76 is its own re-export in `detector.__all__`. | **Dead.** Confirmed. |
| C2 | Unwired Redis Streams `EventPublisher` (`ingestor/publisher.py` 398 lines, `ingestor/_publisher_codec.py` 102 lines, and `ingestor/_stream_reply.py` 62 lines, which only `publisher.py` imports) | none. Imported only by `ingestor/__init__.py` (re-export). `pipeline.py` passes trades in-process and never publishes to a stream. | No. EA-73 is its own re-export. RP-79 says Redis provides "pub/sub", but nothing at runtime uses pub/sub or streams, so that README line describes no delivered behaviour. | **Dead.** Confirmed. |
| C3 | Deprecated WebSocket handler (`ingestor/websocket.py`, 382 lines) and the direct `websockets` dependency | none. Imported only by `ingestor/__init__.py` (re-export). `websockets` is imported only by `websocket.py`. | No. RP-56 / EA-25 (`POLYMARKET_WS_URL` is accepted with a `ws://`/`wss://` scheme, warns, and is never used) is implemented in `config.py` (`_validate_websocket_url`, `_warn_about_deprecated_websocket_url`), which does not import `websocket.py`. RP-75 only says the handler is "retained". EA-60 and EA-73 are the handler and its re-export. | **Dead.** Confirmed. Deleting it does not change the `POLYMARKET_WS_URL` behaviour. |
| C4 | Deprecated `POLYMARKET_API_KEY` shim (`deprecated_api_key.py`, 31 lines) | **yes.** `config.py:PolymarketSettings.api_key` is typed `DeprecatedApiKey`, whose validator emits the deprecation warning at settings load; `config_summary.py:print_config_summary` prints `api_key_deprecation_message()` in `--config-check`. | **Yes: RP-57 and EA-26.** The README promises the variable is "Accepted with a warning and ignored". | **Not dead. Cannot be confirmed as serving no RP or EA item.** See below. |

### C4 detail

`deprecated_api_key.py` is the live implementation of a documented, deprecated setting. If it and
the `api_key` field are deleted, every settings class keeps `extra="ignore"`, so a user who still
sets `POLYMARKET_API_KEY` gets no warning and no error: the variable is silently ignored. That is a
change to RP-57 and EA-26, not a dead-code removal. The README (line 131) already says the setting
"Will be dropped in a later release", so the cut is allowed, but the deleting PR must also:

- end the deprecation window explicitly in `CHANGELOG.md` and remove the README row (line 131);
- update `config_summary.py`, `tests/test_api_key_deprecation.py` (133 lines) and the
  `POLYMARKET_API_KEY` cases in `tests/test_config.py`;
- decide whether a set `POLYMARKET_API_KEY` should then be ignored silently or rejected.

## What the follow-up deletion must also touch

| Item | Tests | Other references |
|---|---|---|
| C1 | `tests/detector/test_sniper.py`, `tests/detector/test_sniper_edges.py` (659 lines with `typings/sklearn/`) | `detector/__init__.py` (`SniperDetector`, `SniperClusterSignal`); `detector/models.py:SniperClusterSignal`; `pyproject.toml` `scikit-learn`, `numpy`; `uv.lock`; README lines 191, 233, 262 |
| C2 | `tests/ingestor/test_publisher.py`, `test_publisher_codec.py`, `test_publisher_edges.py`, `test_stream_reply.py` (759 lines) | `ingestor/__init__.py`; `scripts/mutation_gate.py:ENROLLED_MODULES` lists `ingestor._publisher_codec`; README line 294 ("Caching and pub/sub") |
| C3 | `tests/ingestor/test_websocket.py`, `test_websocket_edges.py`, `test_websocket_host_properties.py`, `test_websocket_issue93.py` (1,190 lines) | `ingestor/__init__.py`; `pyproject.toml` `websockets`; `__main__.py:configure_logging` quiets the `websockets` logger (harmless if left); README line 231 |
| C4 | see above | `scripts/mutation_gate.py:ENROLLED_MODULES` lists `deprecated_api_key` |
| all | | `quality/checks.json` names `publisher.py`, `_publisher_codec.py`, `_stream_reply.py`, `websocket.py`, `sniper.py` and `deprecated_api_key.py` in an enrolled control's `--include` list. AGENTS.md says `quality/checks.json` "may only ever grow" and enrolled controls must not be removed or reordered; removing paths of deleted files from an existing control's argument list needs that rule read and, if necessary, an owner decision before the deletion PR. |

## Other unreachable code found during this audit

These are not part of C1-C4. The following records preserve the audit findings and subsequent dispositions.

| Item | Finding | RP/EA |
|---|---|---|
| `detector/scorer.py:RiskScorer` `redis` and `key_prefix` parameters, `DEFAULT_REDIS_KEY_PREFIX = "polymarket:dedup:"` | Removed under `PIT-DEC-014` (#299): the constructor accepts neither parameter (`src/polymarket_insider_tracker/detector/scorer.py:173-195`); the signature regression is `tests/detector/test_scorer.py:215-220`. The historical audit found the stored fields were never read and no key with this prefix was written. | EA-69 only |
| `storage/repos.py:RelationshipRepository`, table `wallet_relationships` | Removed under PIT-DEC-027 (#323): no runtime consumer outside the repository and its re-exports; a reversible migration drops the table. External data migration is documented in `CHANGELOG.md`. | EA-63 only |
| `ingestor/trades_source.py:TradesSourceClient` (v1 envelope, 10,000-row page, `offset=10000`) | Historical finding: custom URLs outside `/v2/trades` reached the v1 client. Removed under PIT-DEC-014 after v2 alignment in #289; see [CHANGELOG.md:3](../../CHANGELOG.md#L3) and merged #339 (`553b574`). | RP-66, EA-55, EA-U4 |


### Issue #300 follow-up

The candidate above was assessed before #289. Every accepted custom URL now uses the v2
envelope; #300 removed `TradesSourceClient` and its v1-only page protocol in #339 (`553b574`).
PIT-DEC-014 scheduled both removals after v2 alignment ([decisions:146](../decisions/README.md#pit-dec-014--schedule-removal-of-unused-riskscorer-redis-parameters-and-legacy-tradessourceclient-after-v2-envelope-change)); the scorer removal landed in #338 (`7e277b4`).
The formerly open wallet decision was resolved by [PIT-DEC-027](../decisions/README.md#pit-dec-027--remove-unused-wallet-relationships-storage), and removal landed in #341 (`00bd0ad`), as recorded in [CHANGELOG.md:24](../../CHANGELOG.md#L24). No removal is performed by this reconciliation.
