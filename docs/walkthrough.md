# Newcomer walkthrough

After [creating `.env`](../README.md#run-it-on-live-data), check the default alert path without contacting services:

```bash
uv run --env-file .env polymarket-insider-tracker --config-check
```

With the default `DETECTOR_ALERT_THRESHOLD=0.80`, the output includes:

<!-- walkthrough-default:start -->
```text
  Dry Run: False
  Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)
```
<!-- walkthrough-default:end -->

The best possible score today is 0.450, so the default threshold cannot be reached. To inspect a
reachable configuration without starting the tracker, run:

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --config-check --dry-run
```

The output includes:

<!-- walkthrough-dry-run:start -->
```text
  Dry Run: True
  Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)
```
<!-- walkthrough-dry-run:end -->

The [offline example command](../README.md#see-an-example-alert) runs a fake public trade source and
fake notification channels with the real detector, formatter and local test database. It prints the
sample alert, persists the
assessment as `dry_run`, and verifies no notification or alert deduplication/ambiguity key is
written. Persistence in the application is conditional on `DETECTOR_PERSIST_ASSESSMENTS=true`.
The test uses the 0.40 threshold; the application default stays 0.80.

To monitor public trades in a dry run instead, after [starting the services and migrating the database](../README.md#run-it-on-live-data):

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --dry-run
```

This last command contacts configured external data services; press Ctrl+C to stop it. A live
run only formats an alert if a qualifying trade is observed.
