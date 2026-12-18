# Feature 005 verification evidence

## Clean-checkout quick-start timing receipt (PIT-NFR-016)

The owner selected the manually dispatched `Quick-start timing receipt` GitHub Actions workflow
for this measurement because the jump box has no Docker. A supervisor will run it on the target
main commit and record the resulting receipt in a later PR; no successful timing is claimed here.

The workflow checks out the dispatch SHA, installs the supported Python and uv tools, pre-pulls the
Compose-pinned PostgreSQL and Redis images, verifies that `.venv` is absent, records the uv cache
state without restoring a cache, and blocks the configured product-service hosts before timing.
It runs the README foundation commands through `--config-check` in order, including Compose's
`--wait` readiness option and the disposable migration cycle. It records the commit, host OS and
architecture, Python version, cache state, host blocking, step durations, exit codes, and total in
the job summary and the `quickstart-timing.json` artifact. Any command failure or total of 300
seconds or more fails the job. The receipt excludes image downloads and setup before `uv sync`.

### Recorded timing (run 50221815539)

The supervisor ran the workflow successfully on commit
`4f9d5846df9eb93059ddde790c55bccdd027dc93`:
[GitHub Actions run 50221815539](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/50221815539).
The following values are from its `quickstart-timing.json` artifact.

- Host OS: `Linux-7.0.0-1021-aws-x86_64-with-glibc2.43`; architecture: `x86_64`.
- Python: `Python 3.13.14`.
- uv cache: **warm**. A cold-cache run was not measured. The workflow disables cache restore,
  installs Python before timing, then labels the cache warm if its directory is nonempty; the
  artifact does not establish which operation populated it.
- Product-service hosts blocked: `true`. The workflow maps the configured Polymarket, Polygon,
  Discord, and Telegram hosts to `0.0.0.0` and checks their resolution before timing.

| Step | Seconds | Exit code |
|---|---:|---:|
| `uv sync --locked --all-extras` | 1.864756107 | 0 |
| `cp .env.example .env` | 0.003365755 | 0 |
| `docker compose up -d --wait postgres redis` | 11.524027348 | 0 |
| `uv run --env-file .env python scripts/runtime_services.py --phase all` | 2.537124872 | 0 |
| `uv run --env-file .env alembic upgrade head` | 0.416944504 | 0 |
| `uv run --env-file .env polymarket-insider-tracker --config-check` | 1.833819866 | 0 |

Total elapsed: **18.202473758 s** (18.2 s), under the 300 s threshold. The total is the
workflow's elapsed wall time, including timing overhead between steps. Container images were
pre-pulled outside the timed interval.
