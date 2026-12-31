# Polymarket Insider Tracker

**Goal: detect informed money before the market moves.**

A free, open-source monitor that scores unusually large bets on Polymarket and can alert you on Discord or Telegram. For researchers, journalists and traders who want to see the evidence. Today: a research preview; by default [no alert can fire yet](#what-it-detects).

[![CI](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml)
[![Python 3.11–3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## A bet 70 minutes before the news

At 12:58 a.m. ET on December 28, 2026, a Polymarket account placed its first bet: that the US would strike Cuba.
The market put the chance at roughly 11%. The account had bet $1,127 and collected $9,951
([AP](https://www.click2houston.com/business/2026/12/30/suspicious-polymarket-bets-hit-big-just-before-the-us-strike-on-cuba/)).
The strike was announced 70 minutes after the bet ([BETINT](https://www.betint.net/p/61-brand-new-polymarket-wallets-bet)).
The account was not alone: the analytics firm BETINT counted 61 new accounts with around $17,000 on the strike, and 43 placed their
first bet within an hour of opening the account
([Euronews](https://www.euronews.com/2026/12/30/prediction-market-bets-on-us-attack-on-cuba-draw-scrutiny-over-possible-leaks)).
Timing is not proof, and none of these reports knows who is behind the accounts.

The bets are in public blockchain data, but one small bet says little until someone sets it beside the others. This project
wants to do that while the market is still open. Today, with default settings, it would have missed this case;
[here is what is missing](https://github.com/pselamy/polymarket-insider-tracker/issues/455).

## See an example alert

![Example alert for an invented trade: a $3,250 bet, 32.50% of the market's 24-hour volume of $10,000, with a risk score of 0.45 (LOW) at an alert threshold of 0.400](docs/images/example-alert.svg)

Print it yourself. No keys, no accounts, no Docker; you need Git and [uv](https://docs.astral.sh/uv/) 0.11:

```bash
git clone https://github.com/pselamy/polymarket-insider-tracker.git && cd polymarket-insider-tracker
LOG_LEVEL=ERROR uv run --locked --all-extras pytest tests/integration/test_newcomer_walkthrough.py -qs
```

The second command installs the dependencies, then runs the real detector, scorer and formatter on one invented trade, with
the threshold lowered to 0.40. The test itself contacts no outside service, and the alert appears among the test output.

<details>
<summary>The same alert as text</summary>

<!-- sample-alert:start -->
```text
SUSPICIOUS ACTIVITY DETECTED
==============================

Wallet: 0x7a3c...f91d
Risk Score: 0.45 (LOW); alert threshold 0.400
Market: Will X announce Y by March 2026?
Trade: BUY Yes @ $0.650 | $3,250.00
Size vs 24h volume: 32.50% of $10,000
Signals: Large Position, Niche Market

Wallet: https://polygonscan.com/address/0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d

Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.
```
<!-- sample-alert:end -->

</details>

## What It Detects

![From a trade to an alert: a public trade is compared with its market's 24-hour volume, when that is known, and scored from 0 to 1, higher in a small market. If the score reaches your threshold, a live run can send an alert to the Discord or Telegram channel you set up. For trades of $1,000 or more the wallet's activity is looked up too, but it does not count yet.](docs/images/trade-to-alert.svg)

| Capability | Today | Description |
|------------|-------|-------------|
| **Unusual size** | Counts towards the score | A trade above 2% (default) of the market's 24-hour volume, when that volume is known |
| **Niche market** | Raises the size score; alone, it adds only a little | A market with less than $50,000 of 24-hour volume |
| **New or quiet wallets** | Recorded, does not count yet | A wallet with fewer than 5 Polygon transactions trading $1,000 or more |
| **Funding chains** | Recorded as context, never scored | A best-effort trace of where the wallet's money came from: ERC20 USDC transfers only (bridged `USDC.e` and native USDC, `profiler/funding.py`); native MATIC transfers are not traced |

**With default settings, no alert can fire.** The best possible score today is 0.450 and the default threshold is 0.80; you can
lower the threshold. New-wallet activity is recorded when a working Polygon endpoint is set, but does not count towards the
score yet. The tracker never places a trade.

24-hour volume refreshes every cycle for the top 2,100 active markets and rotates through other open
markets in bounded pages, which can go stale between visits; wallet data needs a working
Polygon endpoint (`POLYGON_RPC_URL` in `.env`), and the default one may require a key ([#437](https://github.com/pselamy/polymarket-insider-tracker/issues/437)).
No signal looks at many new accounts taking the same side of one market ([#455](https://github.com/pselamy/polymarket-insider-tracker/issues/455)).
There is no backtest yet. The [scoring contract](docs/scoring.md) has the exact rules and limits.

## Run it on live data

This path uses Docker Compose to run PostgreSQL and Redis. Use Git, [uv](https://docs.astral.sh/uv/)
0.11, and Python 3.11–3.13. Start in the repository directory from the example above.

```bash
uv sync --locked --all-extras
cp .env.example .env
```

Edit `.env` if the default loopback ports or development credentials conflict. The
health server has no login and listens on all network interfaces (`0.0.0.0`) by default; set
`HEALTH_HOST=127.0.0.1` to keep it on your machine. The application and Alembic share the
Psycopg 3 `DATABASE_URL` in `.env`.

```bash
docker compose up -d --wait postgres redis
uv run --env-file .env alembic upgrade head
uv run --env-file .env polymarket-insider-tracker --config-check
uv run --env-file .env polymarket-insider-tracker
```

The config check runs offline. The last command monitors live data from Polymarket and Polygon
until you press Ctrl+C. To get alerts, set `DISCORD_WEBHOOK_URL` or both `TELEGRAM_BOT_TOKEN` and
`TELEGRAM_CHAT_ID` in `.env`, and set `DETECTOR_ALERT_THRESHOLD` to 0.45 or less. Add `--dry-run` to send nothing.
The last two commands also accept `python -m polymarket_insider_tracker` in place of `polymarket-insider-tracker`.

## Documentation

- [Service checks](docs/service-checks.md) covers disposable migration verification, local ports, health and metrics.
- [Newcomer walkthrough](docs/walkthrough.md) shows the default alert status and how to configure a dry run.
- [Migration notes](docs/migration-notes.md) covers CLI flags, trade proxies, the PostgreSQL driver and Adminer.
- [CLI and environment variables](docs/configuration.md) lists flags, exit codes, defaults and accepted settings.
- [Trade ingestion](docs/trade-ingestion.md) explains polling limits, checkpoints and data gaps.
- [Alert delivery and data](docs/alert-data.md) describes dry-run writes, deduplication and what recipients receive.
- [Troubleshooting](docs/troubleshooting.md) helps diagnose missing trades, database errors and missing wallet data.

## Architecture

Size detection (market data from Gamma and CLOB) and wallet detection run side by side. The score
waits for both.

```
Public trades query ──> Ingestor ──┬──> Size detection ────┬──> Scorer ──> Alerter
(data-api, polled)      (poller)   │    (Gamma, CLOB)      │              (Discord/TG)
                           │       └──> Wallet detection ──┘
                     Redis boundary     (Polygon RPC)
```

| Module | Purpose |
|--------|---------|
| `ingestor/` | Near-real-time trade poller (strict rows, durable Redis boundary, loss detection), CLOB and Gamma market-data clients, metadata sync and the health server |
| `profiler/` | On-chain Polygon wallet analysis, entity data, and best-effort funding-chain enrichment (research context only; does not affect live risk scores) |
| `detector/` | Size anomaly detection and risk scoring (operational) and observation of low-activity proxy wallets, which does not count towards the score yet (`FreshWalletDetector`) |
| `alerter/` | Multi-channel dispatch (Discord webhooks, Telegram bot) with dedup |
| `storage/` | SQLAlchemy ORM + Alembic migrations (PostgreSQL) |
| `pipeline.py` | Orchestrator wiring all components together |
| `shutdown.py` | Graceful SIGTERM/SIGINT handling with cleanup callbacks |

## Contributing

Open an issue or a pull request. [CONTRIBUTING.md](CONTRIBUTING.md) explains setup, tests and review.

- [Supported runtime](docs/supported-runtime.md): Python versions, operating systems and uv.
- [Verification profiles](docs/verification-profiles.md): the local checks and what each one covers.
- [Recording plan](docs/recordings/README.md): a list of planned scenes; nothing is recorded yet.

## Disclaimer

This software is provided for **educational and research purposes only**.

- Trading prediction markets involves significant financial risk
- This tool does not constitute financial advice
- Insider trading is illegal in regulated markets; this tool is for transparency and research
- Users are responsible for compliance with applicable laws

## License and security

[MIT License](LICENSE). The [security policy](SECURITY.md) covers supported versions and private vulnerability reporting.
