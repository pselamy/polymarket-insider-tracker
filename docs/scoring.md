# Detection and scoring contract

> Moved from the "What It Detects" section of the [README at `0517658`](https://github.com/pselamy/polymarket-insider-tracker/blob/0517658/README.md), with the corrections in [#474](https://github.com/pselamy/polymarket-insider-tracker/issues/474).
> Records that cite `README.md` line numbers refer to earlier versions of that file.

Near-real-time monitoring of suspicious Polymarket trading patterns (size anomalies relative to usable 24-hour market volume with niche-market context, low-activity proxy-wallet observations, and best-effort funding-chain enrichment), heuristic risk scoring with versioned `004.1` evidence envelopes, and deduplicated Discord/Telegram alert delivery.

| Capability | Status | Description |
|------------|--------|-------------|
| **Size Anomalies** | Operational (Scoring) | Trade notional `> 2%` (`DETECTOR_SIZE_VOLUME_THRESHOLD`) of usable 24-hour Gamma USD volume (`0–600 s` recency window). Order-book depth impact is **non-operational** (`FR-006`). |
| **Niche Market Context** | Operational (Size Modifier) | `1.5x` multiplier on size confidence (or `0.20` base confidence when the size rule does not fire and the trade is `$500` or more) when usable 24-hour volume is `< $50,000`, or from a real niche-prone category (`science`, `tech`, `finance`, `other`) only when no volume value was observed (`unavailable` or `missing`). Modifies the size group; never counted as a separate detector group (`FR-001`, `FR-005a`). |
| **Low-Activity Proxy Wallets** | Operational Observation (Non-Scoring Pre-T027) | Proxy-wallet (`proxyWallet`) Polygon transaction count `< 5` (`DETECTOR_FRESH_TRANSACTION_BOUNDARY`, exclusive `< B`) on trades `>= $1,000`. Live wallet age has no operational source (`age_state = unknown`); before T027 qualification (`wallet.group_status = unqualified_pre_T027`), observations are recorded in the `004.1` evidence envelope with `confidence = null`, contribution `0`, and `signals_triggered` excluding the wallet group (`FR-007a–c`, `FR-008`). |
| **Funding Chains** | Enrichment Only | Best-effort Polygon ERC20 USDC transfer tracing only (bridged `USDC.e` and native `USDC` via `profiler/funding.py`; native MATIC transfers are not traced), persisted as research context for candidate wallets; never affects risk score, signal count, or alert wording (`FR-013`). |
| **Backtesting & Calibration** | Deferred | Persisted `risk_assessments` rows provide future-compatible research records; no executable backtest or statistical calibration workflow exists in this release (`FR-014`). |

Size confidence is `min(ratio / threshold, 3) / 3 * 0.5`, so by default it stops growing at 6% of 24-hour volume.

Risk scoring combines signals with the algorithm's immutable default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`, `niche_market: 0.25`). The two-group `1.2x` multi-signal bonus is applicable only post-T027 when both signal groups score; the unreachable `3+` signal bonus branch is removed while `multi_signal_bonus_3` stays in `scoring_config` as a neutral compatibility key (`FR-011`). In the default pre-T027 posture only the size group scores, so the maximum attainable score is **0.450** (`0.75 * (0.35 + 0.25)`), below the default `0.80` alert threshold (`DETECTOR_ALERT_THRESHOLD`). The runtime discloses `default alert path unreachable` on the startup log, `--config-check` (`Alert Path:`), and `/health` (`alert_path`). Every persisted assessment records `scoring_algorithm_version = "004.1"` and a `004.1` evidence envelope; rows with a failed size detector record the failure without evaluation evidence; rows created before versioning existed are labeled `legacy-unversioned`. Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice (`FR-017`).

For the canonical evidence schema and threshold settings, see the
[scoring configuration contract](../specs/004-truthful-detection-contract/contracts/scoring-config.md),
the [truthful detection contract specification](../specs/004-truthful-detection-contract/spec.md),
and [CLI and environment variables](configuration.md).
