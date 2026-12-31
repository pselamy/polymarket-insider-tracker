# Cuba trade replay protocol

**Status** — Pre-registration proposal for [#455]. No market requests, selections, or replay results
exist for this study. Freeze this protocol and record the owner’s approval before collecting any
data. The issue authorizes preparing the offline tool. The study inputs, data retention and live
request budget remain subject to separate review.

## Page 1 — Study design

Replay the fixed UTC interval **2026-12-21 00:00 through 2026-12-29 00:00 exclusive** for the
Cuba contract in [#455]. Report the full window and separately count flags strictly before the
operation time if an independently sourced UTC cutoff can be frozen before scoring. Describe the
timing as reported by the cited sources in the issue. Resolve the exact condition ID from an
owner-supplied catalog or confirmed ID before access. Collect the whole history the
[trade API] serves for that condition, following every cursor to its terminal page. The condition
query ignores dates. Replay every participant row, across every outcome and BUY and SELL side,
using the all-participant walk. Obtain a parallel taker-only walk for volume because that response
counts each fill once. Both walks are subject to the three-year serving window and documented
minimum of 0.01 shares. Exhausting the cap, malformed pages, or ambiguous captures blocks a
complete-market result.

**Comparison rule.** From a frozen, owner-supplied catalog with as-of-December-21 UTC snapshot
fields, take the five nearest by absolute log ratio of prior-24-hour USD turnover among other binary
markets on whether a named state carries out a kinetic military action by a fixed deadline, with
turnover between 0.5× and 2× and scheduled time left within 24 hours of the Cuba contract’s. Break
ties by ascending lowercase condition ID. Use the same calendar observation window and the same
source, protocol version and turnover definition for the target and controls. Seal the catalog
provenance, eligible set, cutoff and selected IDs before any study trades are read. If fewer than
five qualify or the snapshot is unavailable, record insufficient controls and stop the comparison.
The request budget assumes the catalog and IDs are provided offline.

A reviewer blinded to scores will use timestamped public sources to mark a control as having an
independent market-relevant event, having no identified event, or having insufficient evidence.
Retain all selected controls and their labels. A comparison requires five with no identified event
and complete coverage. “False alarm” means a flag in one of those controls, a proxy for nuisance
alerts. Count unique wallet-address flags per market at the configured threshold and report raw
trade-level counts as well. **Any flags in two or more of five controls in either run make that
posture unusable for this study.** Use the same two-of-five limit for a future group replay, counting
flagged markets and reporting deduplicated group episodes. With today’s scoring, neither run can
reach the alert threshold. Zero flags are therefore expected in all six markets. Publish score
distributions and market-by-market denominators, and show any missing histories separately.

Process timestamps in ascending order. The trade itself is observable when scored. Any
cross-trade context uses only strictly earlier seconds. For volume use taker notional in
`[t − 24h, t)`, holding out the current second because the order within a second is unavailable in
the documented trade rows. Use no later prices, metadata snapshots, resolution, trading activity,
or back-filled identity data as features. With no verified contemporaneous market category, use
the detector's minimal metadata path. A zero-volume window gets the detector's normal
nonpositive-volume handling. Historical depth, funding, Polygon transaction count at the trade,
and account creation are unavailable in these captures. Differences from a point-in-time live feed
can include backfilled/missing trades and indexing delay.

For the counterfactual, walk `user` with `start=1`, fixed `end` equal to the last second of the
observation window, and all participants enabled. Fetch those histories only for addresses with
a trade of at least the detector’s default $1,000 in the interval. Use rows for the same proxy
address and require a terminal walk containing the evaluated observation. The substitute is
**time since the first observed trade on Polymarket**. The first is used only when its timestamp is
at or before assessment. Missing, inconsistent or capped histories are unknown. This measure
cannot identify the owner of an address.

Run the real size detector in both postures. Use the default risk scorer in one and the existing
T028 two-group score for the counterfactual. Include the wallet term only if the proxy age is
within the wallet detector’s default 48 hours and the trade passes its default minimum. Use the
existing evidence tool’s proposed confidence of 0.500 for unknown on-chain age, without
manufacturing a nonce or feeding trade age to the chain detector. This is a sensitivity test, not
evidence for the T027 gate. The default ceiling is 0.450 and the proxy ceiling is 0.780 with this
confidence and no book-depth score. Both use the inclusive 0.800 threshold. The first replay
measures how far each score falls below it. Report `0.800 − score` for each trade and the smallest
gap per market and posture, alongside the score deltas. See [reachability], [#325] and [#305].

## Page 2 — Offline execution and owner decision

The two commands below read or write one operator-controlled capture directory outside the
repository. Use integer UTC epoch seconds for `START` and exclusive `END`.

```bash
uv run python -m scripts.pit455.replay --folder=DIR --condition=ID --start=START --end=END
```

For an approved collection, the separate `scripts.pit455.fetch` command takes the same four flags,
a required `--cap`, and `--scope=participants`, `volume`, or `wallets` (in that order per market).
The cap is cumulative across commands sharing `DIR`. Stop and review failures, coverage and budget
before resuming from the last recorded cursor. The local analysis writes JSON lines with shortened
wallet addresses, timestamp, side, outcome token, price, scores, threshold decisions, proxy age and
availability, and a research disclaimer. Keep the report local unless its release is permitted.
The test corpus is invented.

| Destination and query | Purpose |
| --- | --- |
| `https://data-api.polymarket.com/v2/trades?condition=ID&taker_only=false&limit=1000` | All participants |
| `https://data-api.polymarket.com/v2/trades?condition=ID&taker_only=true&limit=1000` | One row per fill for volume |
| `https://data-api.polymarket.com/v2/trades?user=ADDRESS&taker_only=false&start=1&end=LAST_SECOND&limit=1000` | Proxy history |

Continuation uses the same filters and `cursor` instead of `limit`. There are no other destinations
in the budget. The minimum for six complete markets is **12** requests if each of the two market
walks fits one page and there are no eligible addresses. The planning estimate is **120** requests
(12 walks × 5 pages plus 50 eligible address histories × 1.2 pages). These are sizing assumptions,
not observed volumes or a statistically established forecast. The requested hard maximum is
**300 attempts** total, including the pilot, failed attempts, and resumes in the same directory.
Allow up to three pages per address history at a fixed end second. Longer histories are recorded
as unknown. Market walks have no separate page limit inside the total budget. A capped run may
therefore be incomplete.

At most one attempt starts every two seconds, serially, with a 15-second request deadline, no
redirects and no automatic retries. The HTTP client uses the same deadline as the overall attempt
([#484]). Budget 0.4, 4 and 10 minutes of pacing at 12, 120 and 300 attempts
respectively, plus response time. At those counts the request-deadline envelopes including pacing
are 3.4, 34 and 85 minutes, excluding local processing and operator pauses. On 429/503 stop and
honor any provider wait before resuming. Use the same directory and keep the ledger.

If collection and local retention are approved, start with a cumulative cap of **one** for the
target all-participant first page. Inspect the row count, oldest timestamp and cursor state. If
there is a cursor, separately authorize raising the cumulative cap to **two** to read the next page
and measure time coverage and eligible address density. If the first page is terminal, the second
request can instead read the first taker-only page. These requests can establish exact counts for
terminal walks and improve the estimate. A nonterminal keyset page provides no total, so a
nonterminal pilot cannot fix an exact full-study count. Confirm the revised cap separately.

**Storage decision.** The [global Terms of Use, §3.2 and §4.1][terms] restrict use of extraction
tools to “scrape or otherwise remove data” and describe a license “solely intended to allow you to
access, use or otherwise interact with” the interfaces. Section 3.2 also restricts access/use by
capital-market clients or data distributors and commercial redistribution to them without written
agreement, including for derived data. The anonymous API docs describe access and identify the
OpenAPI description as MIT. They do not establish a license for retaining or publishing response
data. Until permission for this automated collection, local retention scope and any report
publication is confirmed, store only invented pages and methodology. If permitted, keep approved
captures for the approved period off Git. The fetcher retains cursor and request parameters and
only trade fields needed by the parser, dropping profile fields. Never commit unlicensed data. Approval of the request count alone does not establish retention or publication
rights.

The historical [SniperDetector removal] predates this protocol. The separate [group spec] gives
research requirements without wiring in a detector. Reuse the approved recorded pages as input
to the later offline group-signal evaluation without making another request for those pages.
Report any gaps in coverage for that signal separately. The decisions on [#437], [#438], [#443],
[#325] and [#305] remain pending real evidence. Local synthetic tests are the first verification
step. A provider-permitted recording and independently reviewed run are required before closing
[#455].

## After the first replay — Standing detector evaluation

After the first replay has been reviewed, plan one evaluation task per publicly reported case
with usable trade history, starting with Cuba and the January Venezuela market. Label cases
“reported as suspicious.” For each case, select several times as many comparable ordinary markets
and freeze the selection before seeing detector results. Use recordings approved for retention
and keep some entire cases and their matched markets unseen during tuning for a final evaluation.

Feed trades in time order using only information available at each trade. Report which reported
accounts were flagged, how long before the event, and the number of ordinary markets with flags
per 1,000 ordinary markets evaluated. Include the underlying count and denominator.

Compare the effort of implementing and maintaining a [Harbor] evaluation with that of a plain
regression test for the deterministic detector before choosing a runner. This follow-up comes
after the first replay under the [owner’s evaluation proposal].

[#484]: https://github.com/pselamy/polymarket-insider-tracker/issues/484
[#455]: https://github.com/pselamy/polymarket-insider-tracker/issues/455
[#325]: https://github.com/pselamy/polymarket-insider-tracker/issues/325
[#305]: https://github.com/pselamy/polymarket-insider-tracker/issues/305
[#437]: https://github.com/pselamy/polymarket-insider-tracker/issues/437
[#438]: https://github.com/pselamy/polymarket-insider-tracker/issues/438
[#443]: https://github.com/pselamy/polymarket-insider-tracker/issues/443
[trade API]: https://docs.polymarket.com/api-reference/feeds/list-trades
[terms]: https://polymarket.com/tos
[reachability]: reachability.md
[SniperDetector removal]: https://github.com/pselamy/polymarket-insider-tracker/pull/255
[group spec]: ../contracts/455-group-signal.md
[Harbor]: https://github.com/laude-institute/harbor
[owner’s evaluation proposal]: https://github.com/pselamy/polymarket-insider-tracker/issues/455#issuecomment-8237896794
