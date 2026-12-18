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
