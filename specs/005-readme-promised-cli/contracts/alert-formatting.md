# Interface Contract: Alert Research-Only Statement, README Sample & Outbound Payload Disclosure

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-043`, `FR-049`, `FR-060`, `NFR-013`, `SC-006`

______________________________________________________________________

## 1. Canonical Research-Only Disclaimer (`FR-060`)

Every formatted alert produced by `AlertFormatter.format()` (`src/polymarket_insider_tracker/alerter/formatter.py:96-135`) — across **both** `"compact"` and `"detailed"` verbosity modes — MUST carry the exact canonical sentence (matching `README.md:193`, `FR-060`, slice 004 `FR-017`, and Constitution Principle I):

```python
RESEARCH_DISCLAIMER = (
    "Heuristic research signals are evidence for investigation, "
    "not proof of illegal activity or financial advice."
)
```

### Exact Placement per Alert Format

| Surface on `FormattedAlert`                                              | Exact Rendering                                                                                                                                                                                                                                                                                                        | Notes & Constraints                                                                                                                                                                           |
| ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `plain_text` (`_build_plain_text`, `formatter.py:361-393`)               | Blank line after link lines, followed by:<br>`Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.`                                                                                                                                                     | Present in both `"compact"` and `"detailed"` verbosity modes. Pinned by `tests/test_readme_sample.py` (`FR-049`).                                                                             |
| `discord_embed` (`_build_discord_embed`, `formatter.py:213-269`)         | `embed["footer"]["text"]` set to:<br>`Polymarket Insider Tracker \| Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.`                                                                                                                                     | 139 characters (Discord embed footer limit is 2,048 characters). Replaces `"Polymarket Insider Tracker"` at `formatter.py:264`. Present in both `"compact"` and `"detailed"` verbosity modes. |
| `telegram_markdown` (`_build_telegram_markdown`, `formatter.py:285-325`) | Blank line after link lines, followed by italicized MarkdownV2-escaped sentence:<br>`_Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice\._`                                                                                                                 | Escaped through `_escape_telegram_markdown(RESEARCH_DISCLAIMER)` (`formatter.py:327-351`, escaping `.` → `\.`). Present in both `"compact"` and `"detailed"` verbosity modes.                 |
| `body` (`_build_body`, `formatter.py:150-185`)                           | Detailed mode: blank line followed by `Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.`<br>Compact mode: newline followed by `Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.` | Guarantees every text attribute on `FormattedAlert` (`body`, `plain_text`, `telegram_markdown`, `discord_embed`) carries the disclaimer.                                                      |

### `tests/detector/test_capability_consistency.py` Strengthening (Not Weakening)

At `4380f24`, `tests/detector/test_capability_consistency.py:63-69,817-832` checks `PROHIBITED_TERMS = ("insider trading confirmed", "illegal", "guaranteed profit", "financial advice", "buy now")` by case-insensitive substring search over `alert.title`, `alert.body`, `alert.plain_text`, `alert.telegram_markdown`, and `str(alert.discord_embed)`.

Because `RESEARCH_DISCLAIMER` explicitly negates `"illegal activity"` and `"financial advice"`, the implement step MUST **strengthen** `test_capability_consistency.py` (never delete or loosen `PROHIBITED_TERMS`):

1. Assert that `RESEARCH_DISCLAIMER` (or its Telegram MarkdownV2-escaped form) appears in **every** alert payload surface (`body`, `plain_text`, `telegram_markdown`, and `discord_embed["footer"]["text"]`) across both `"detailed"` and `"compact"` verbosity.
1. Strip the exact `RESEARCH_DISCLAIMER` (and its escaped Telegram form) from each surface, and assert that **zero** `PROHIBITED_TERMS` appear anywhere in the remaining alert text or title.

______________________________________________________________________

## 2. Matching `README.md` Sample Alert Block (`FR-049` + `FR-060`)

When `FR-060` lands, `README.md:199-213` MUST be updated in the same commit to match `AlertFormatter(verbosity="detailed").format(_fixture_assessment()).plain_text` verbatim, keeping `tests/test_readme_sample.py:122-130` green:

```text
SUSPICIOUS ACTIVITY DETECTED
==============================

Wallet: 0x7a3c...f91d
Risk Score: 0.45 (LOW)
Market: Will X announce Y by March 2026?
Trade: BUY Yes @ $0.650 | $3,250.00
Size vs 24h volume: 32.50% of $10,000
Signals: Large Position, Niche Market

Wallet: https://polygonscan.com/address/0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d

Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.
```

______________________________________________________________________

## 3. Outbound Alert Payload Disclosure (`NFR-013`)

[Alert delivery and data](../../../docs/alert-data.md#outbound-alert-data) MUST include an explicit "Outbound Alert Data" disclosure enumerating every field transmitted off-host when `DISCORD_WEBHOOK_URL` or `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` are configured (and `--dry-run` is not active), verified against `src/polymarket_insider_tracker/alerter/formatter.py:137-148,213-269,285-325`, `src/polymarket_insider_tracker/alerter/channels/discord.py:80-86,144-150`, and `src/polymarket_insider_tracker/alerter/channels/telegram.py:103-113,175-183`:

| Category         | Fields Transmitted to Discord Webhook / Telegram Bot API                                                                                                                                                                                                                             |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Wallet identity  | Truncated wallet address (`0x1234...5678`) in display text **and** full 42-character wallet address inside the Polygonscan URL (`https://polygonscan.com/address/<wallet>`).                                                                                                         |
| Market context   | Market title (or slug fallback) and Polymarket event URL (`https://polymarket.com/event/<slug>` when market slug is present).                                                                                                                                                        |
| Trade details    | Side (`BUY`/`SELL`), outcome label, execution price (`$0.000`), and trade notional (`$0,000.00` USDC).                                                                                                                                                                               |
| Volume & scoring | Size-vs-24h-volume comparison (detailed verbosity, when size anomaly fired), composite risk score (`0.00`), risk level (`LOW`/`MEDIUM`/`HIGH`), triggered signal names (`Large Position`, `Niche Market`), and (Discord detailed verbosity only) size-anomaly confidence percentage. |
| Disclaimer       | Canonical research-only / non-financial-advice statement (`FR-060`).                                                                                                                                                                                                                 |

The disclosure MUST also explicitly state what **never** leaves the host in alert payloads: database or Redis URLs, Polygon RPC URLs, webhook/bot credentials, deprecated API keys, and funding-chain enrichment records (`FR-043`).

______________________________________________________________________

## 4. Funding Chains Wording Alignment (`FR-043`)

`README.md:190` currently describes Funding Chains as `"Best-effort Polygon USDC/MATIC transfer tracing (profiler/funding.py)"`, whereas `FundingTracer` (`src/polymarket_insider_tracker/profiler/funding.py:99-101,108-216,311`) traces only ERC20 USDC transfers (`USDC_BRIDGED` and `USDC_NATIVE`) and does not trace native MATIC transfers.

In feature `005`, `README.md:190` is updated to:

> Best-effort Polygon ERC20 USDC transfer tracing (bridged USDC.e and native USDC via `profiler/funding.py`) persisted as research context for candidate wallets; never affects risk score, signal count, or alert wording (`FR-013`).

## 5. MarkdownV2 Escaping and Bounded Alerts (New in 005, Issue #321)

Apply the [Telegram MarkdownV2 rules](https://core.telegram.org/bots/api#markdownv2-style)
for each position used by the formatter, escaping each listed character with a preceding
backslash:

| Position                       | Characters escaped                                                                                 |
| ------------------------------ | -------------------------------------------------------------------------------------------------- |
| Normal text                    | `\`, `_`, `*`, `[`, `]`, `(`, `)`, `~`, `` ` ``, `>`, `#`, `+`, `-`, `=`, `\|`, `{`, `}`, `.`, `!` |
| Inline code (shortened wallet) | `\`, `` ` ``                                                                                       |
| Link text                      | `\`, `_`, `*`, `[`, `]`, `(`, `)`, `~`, `` ` ``, `>`, `#`, `+`, `-`, `=`, `\|`, `{`, `}`, `.`, `!` |
| Link URL                       | `\`, `)`                                                                                           |

**Length handling is implemented in #331.** Telegram messages MUST fit 4,096 characters after entity parsing. Discord embeds MUST
fit the [documented limits](https://discord.com/developers/docs/resources/message#embed-object-embed-limits):
field values 1,024, title 256, footer 2,048, and combined embed text 6,000 characters.
Keep the disclaimer intact and unaltered. Shorten only upstream free text, in order:
market title, then slug, then outcome, marking shortened text with a visible ellipsis.
Never shorten the disclaimer, scores, amounts, or link targets. If a link target alone
cannot fit after visible free text has been shortened, omit that link while retaining
visible market text, the other fields, and the intact disclaimer; this also applies to
the wallet link. Never refuse to format because a link is too long.

The length guarantee applies to notional and size below 10^15, price from 0 to 1,
and score from 0 to 1. Outside this numeric domain, preserve existing behavior:
do not add validation, refusal, or fallback wording.
