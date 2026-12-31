# Migration notes

## CLI parser migration

- **No prefix abbreviations (`PIT-DEC-007` `#1`)**: Undocumented `argparse` prefix abbreviations (such as `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) are rejected as unknown flags (exit `2`). Pass full canonical flag names (`--dry-run`, `--nodry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`) or `-h`.
- **Typed `cli_flags` Python API replaces `create_parser()` (`PIT-DEC-007` `#3`)**: `polymarket_insider_tracker.__main__.main(argv)` is unchanged. Callers that imported `create_parser()` or passed an `argparse.Namespace` to `apply_cli_overrides()` should migrate to `polymarket_insider_tracker.cli_flags` (`parse_cli_flags(argv)` returning `ParsedCliFlags` with tri-state `dry_run: bool | None`, `registered_flag_names()`, `render_help_text()`, `CliUsageError`) and pass `ParsedCliFlags` to `apply_cli_overrides(settings, parsed)`.
- **No `argparse.ArgumentParser` return value or shim (`PIT-DEC-007` `#4`)**: `create_parser()` and `import argparse` are removed from `__main__.py` with no compatibility shim; callers that previously checked `isinstance(create_parser(), argparse.ArgumentParser)` or called `.add_argument(...)` should construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly.

## Custom proxy migration to Data API v2

- **Breaking change for private v1-format proxies (`FR-021`, `PIT-DEC-006`)**: Previously, setting `POLYMARKET_TRADES_URL` to a custom HTTP(S) proxy whose path was not `/v2/trades` (for example `https://proxy.example.com/trades` or `http://localhost:8080/trades`) fell back to the legacy v1 JSON-array client. Every accepted HTTP(S) `POLYMARKET_TRADES_URL` now speaks the Data API v2 `{data, pagination}` envelope in both production acquisition and `scripts/trades_smoke.py`, while the retired official v1 route (`https://data-api.polymarket.com/trades`) remains rejected at configuration load.
- **Fail-closed behavior if a private proxy still serves v1 JSON arrays**: The tracker fails closed on the first acquisition cycle with terminal `incompatible-schema`, transitions ingestion to `failed`, leaves the durable Redis observation boundary untouched, delivers zero trades, marks `/ready` HTTP `503`, and exits with code `1`.
- **How to migrate**: Upgrade the proxy to serve the documented Data API v2 `{data, pagination}` envelope (supporting `taker_only`, `limit`, `start`, `end`, and `cursor`), or point `POLYMARKET_TRADES_URL` directly at `https://data-api.polymarket.com/v2/trades` (the default). If your proxy cannot yet be upgraded, remain on the prior revision until it is.

## Local ports

Adminer now defaults to `http://localhost:8081` instead of port `8080`.
To retain port `8080`, set `ADMINER_PORT=8080` in `.env` and set `HEALTH_PORT` (or
`--health-port`) to a different port when running the tracker.

## PostgreSQL driver

New configurations use one Psycopg 3 URL for the application and Alembic:

```text
postgresql+psycopg://tracker:dev_password@localhost:5432/polymarket_tracker
```

Bare `postgresql://` and legacy
`postgresql+asyncpg://` values are temporarily normalized with a deprecation warning; migrate them to
the canonical Psycopg spelling. Driver-specific asyncpg query options are rejected before connection.
