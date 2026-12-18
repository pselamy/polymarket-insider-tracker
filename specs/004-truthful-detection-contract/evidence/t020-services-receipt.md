# T020 services evidence receipt

The successful [CI run 50218501321](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50218501321) and its [PostgreSQL and Redis required checks job](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50218501321/job/154880040523) ran at commit `ba4bcf9b1f06ece28f0f711dc715908d9a545040`. The job started PostgreSQL 15 and Redis 7 containers; the services probe reported both reachable.

The job reports these passing node IDs (all in `tests/integration/test_redis_contract.py`):

- `tests/integration/test_redis_contract.py::test_string_values_round_trip_as_bytes[fake]` and its `[real]` parameter, `tests/integration/test_redis_contract.py::test_set_nx_ex_and_ttl_rules[fake]` and its `[real]` parameter, and `tests/integration/test_redis_contract.py::test_pipeline_applies_every_command_in_order[fake]` and its `[real]` parameter exercise the same Redis contracts against fake and real clients. The log also shows paired fake/real cases for streams, checkpoints, and transactional boundary operations.
- `tests/integration/test_redis_contract.py::test_a_real_redis_volume_record_reads_available_then_stale_then_expires`, `tests/integration/test_redis_contract.py::test_v2_default_journey_through_real_postgres_and_redis`, and `tests/integration/test_redis_contract.py::test_v2_default_restart_resumes_the_boundary_and_deduplicates_replay` exercise real-service behavior.
- `tests/integration/test_redis_contract.py::test_dry_run_journey_persists_in_disposable_postgres[stamped]`, `tests/integration/test_redis_contract.py::test_dry_run_journey_persists_in_disposable_postgres[volume-less]`, and `tests/integration/test_redis_contract.py::test_earlier_rows_read_back_unchanged_in_disposable_postgres` exercise PostgreSQL persistence and readback.

The job also passed `tests/integration/test_wallet_relationships_migration.py::test_wallet_relationships_migration_round_trip` using a disposable database. The services profile's `runtime-migrations` phase (a script phase, not a pytest node) reported a temporary database, migration states `005_drop_wallet_relationships`, `004_terminal_errors`, `005_drop_wallet_relationships`, a successful async query, and successful cleanup. This shows an upgrade to head, a one-revision downgrade, and re-upgrade in the disposable database.

**Historical qualification:** The earlier log does not show a downgrade of the whole schema to base followed by a full re-upgrade. The wallet-relationships round trip and the `005` → `004` → `005` phase do not establish that broader exercise.

## Whole-schema completion (2026-12-18)

The successful main push [CI run 50247602951](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50247602951) and its [PostgreSQL and Redis required checks job](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50247602951/job/154974890772) ran at commit `41904495ae7edf64c8f7c4132fe1a84711287b29`. The job log reports `tests/integration/test_schema_migration_roundtrip.py::test_whole_schema_migration_round_trip PASSED`. In a disposable PostgreSQL database, the test verified that downgrade to `base` left no application tables and that the re-upgrade to head reproduced the reflected schema. Together with the earlier parity evidence, this completes T020.
