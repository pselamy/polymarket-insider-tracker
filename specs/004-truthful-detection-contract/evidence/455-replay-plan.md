# Cuba trade replay protocol

The [December 31 owner approval][approval] covers anonymous GET attempts at the trades endpoint
only. The hard maximum counts every attempt across all six markets. The owner requires green #475
checks, merged pre-registration, and a one- or two-page pilot with a fresh estimate before further
collection. The [market seal][seal] is pending because the catalog is unavailable. No study pages,
market selections, or results exist.

## Frozen study design

Replay the fixed UTC interval **2026-12-21 00:00 through 2026-12-29 00:00 exclusive**. [CBS News]
reported that US officials put the operation's start at **02:00 EST (07:00 UTC) on December 28**.
CBS does not establish second-level precision. Freeze an analytic uncertainty band of 15 minutes
each way. Classify times strictly before 06:45 UTC as before, 06:45 through 07:15 UTC inclusive as
uncertain, and strictly after 07:15 UTC as after. This is a sensitivity band around the reported
time, without a claim about the precise first impact. Use these same UTC buckets for all markets.
Without a frozen sourced time, make no before-strike claim.

Follow the condition query to its terminal page. Its date filters do not bound the walk. Score
every deduplicated participant fill across outcomes and sides, using the all-participant walk.
Use a separate taker-only walk for volume, so that each fill contributes once. Both walks are
subject to documented API retention and minimum-size limits. Require complete market walks
before producing the six-market report.

Within the study window, freeze features as of each assessment. Use strictly earlier seconds for
volume and taker notional in `[t − 24h, t)`. Use minimal metadata and the detector's usual handling
for nonpositive volume. Keep later prices, resolution, and identity data out of the replay.
Historical depth, funding, Polygon transaction count at the trade, and account creation are
unavailable. The historical feed may differ from contemporaneous observations.

Fetch each address's all-participant history ending at its first observed study fill in that
market. Require a terminal walk containing that fill for the same proxy address. Reuse its first
observed trading second for later fills by the same address. This is trade age as observed in the
served history. Missing, unmatched and capped histories stay unknown. Report them beside every
count. Include below-minimum addresses for the offline group signal. In the individual
counterfactual, credit the wallet term only for trades meeting the detector's minimum and age
horizon. Use the existing experimental confidence for unknown on-chain age. This does not qualify
the on-chain detector or establish anyone's account creation time.

## Comparison seal and catalog decision

Freeze a projected catalog before the first trade request. The study target is the question
“US strike on Cuba by December 31?” from #455. Use a single numeric topic tag shared with
that target. The owner must record the tag ID and its provenance in the approval before the
list request. This is the one topic judgment. Prefer the already proposed Geopolitics tag
if independently established for the target. A matching market has a UTC scheduled end
within 24 hours of the target, inclusive, and distinct Yes/No outcome identifiers. Exclude
the target's event and any market whose question or event slug contains the whole words
Cuba, Cuban or Havana, case-insensitively. This deliberately excludes all such references.
Aliases absent from those fields cannot be detected by the rule.

Sort by the hexadecimal SHA-256 digest of the UTF-8 bytes of
`PIT #455 comparison market draw v1:` followed immediately by the lowercase condition ID.
Break a digest tie by condition ID. Keep the first market per event slug, then the first
five distinct events. Derive the designation `comparison` mechanically. No event or outcome
is adjudicated, so comparison flags describe nuisance frequency in this sample, without an
estimate of false alarms against externally verified negatives. A current list can differ
from the universe that existed at the start of the study. The draw needs no turnover archive.
Markets may be very different sizes. Report observed USD turnover from deduplicated taker
trades after the draw, plus counts per 1,000 participant fills and per account, alongside
plain counts and denominators.

The [documented trades feed][trade API] cannot supply the comparison catalog. Separate owner
approval is required for up to five anonymous GET attempts at
`https://gamma-api.polymarket.com/events/keyset`, within the same 300-attempt ledger. The
[provider's List Events documentation][markets] names `limit`,
numeric `tag_id`, `after_cursor` (from `next_cursor`), and repeated `version=v1&version=v2`
(to include both protocols). The list uses `limit=100` within the published
[1–500 event page range][event page size]. Omitting `closed` includes open and closed events.
Apply the scheduled date rule locally to each nested market. The five-page limit can
stop the draw if the tag returns more than the verified page size allows.

After approval lands, run `uv run python -m scripts.pit455.catalog` on the single collection
machine. The command refuses while its approved reference and tag are pending. It saves only
condition IDs, questions, event slugs, the tag ID, scheduled end, protocol and the Yes/No
mapping (see [Market Details][market details]). A private checkpoint includes the opaque next
cursor. The command emits only the attempt total and writes a proposed seal locally. It
keeps no raw response, price, turnover, result or lifecycle state. A nonterminal fifth attempt,
missing target or fewer than five eligible events stops sealing. The maintainer verifies the
target, provenance and projected input, then commits the [seal] for owner review before trades.

## Frozen report and acceptance measures

Publish one report with the same columns for the case and all five controls, overall and by
timing bucket. Rank every observed address by maximum default score and maximum wallet-proxy
score, breaking ties by address before shortening. The proxy score is a lower bound when the
history is unknown. Show unique-address and trade counts at inclusive thresholds **0.400, 0.450,
0.730, 0.780, and the production default**. Exclude unknown age from proxy flag counts and
retain the unknown-age account and trade counts beside both postures. A near miss is a score
in the fixed 0.050 band below its research threshold, including the bottom and excluding the
threshold itself. Use **[0.400, 0.450)** for default and **[0.730, 0.780)** for the known-history
proxy. For an account use its maximum score in the relevant bucket.

The current default and proxy ceilings are 0.450 and 0.780. Neither reaches the production
default of 0.800. Include that threshold for context. At the two research thresholds, one or
more flags in **at least two of five** comparison markets exceeds the study nuisance limit for the observed inputs.
Show group direction totals, unmapped trades, malformed rows by market walk, and unknown
wallet-age counts. With partial wallet coverage, report observed proxy flags and group
episodes as descriptive counts, suppress the yes/no decisions for those two postures, and
make no absence or full-population claim. Observed group episodes can change in either
direction when additional wallet histories are incorporated. The [group signal][group spec] parameters were
drawn from this case. Cuba provides no independent evidence for them.

Publish only aggregate counts, scores/ranks by shortened address, and coarse time buckets.
Keep prices, exact trade timestamps, outcome tokens, raw pages, and full addresses local.
Suspicious timing is not proof.

## Collection commands and limits

The owner budget and collection limits live in `scripts/pit455/protocol.py`. The client uses
the shared official v2 trades URL from the ingest package. In a checkout containing the
owner-approved seal, refresh the fixed local reference used to verify that the seal landed
on upstream main. Omit these commands until owner review, green checks and merge.

```bash
git fetch https://github.com/pselamy/polymarket-insider-tracker.git main:refs/remotes/pit455-upstream/main
CAPTURE="$HOME/.local/state/pit455"
START=$(date -u -d '2026-12-21 00:00' +%s)
END=$(date -u -d '2026-12-29 00:00' +%s)

# Set TARGET to the target condition in the merged seal.
uv run python -m scripts.pit455.fetch --folder="$CAPTURE" --condition="$TARGET" --start="$START" --end="$END" --mode=pilot --scope=participants --cap=2
uv run python -m scripts.pit455.fetch --folder="$CAPTURE" --condition="$TARGET" --start="$START" --end="$END" --mode=estimate

# Set ID to one sealed condition and CAP to the approved additional attempts for this invocation.
uv run python -m scripts.pit455.fetch --folder="$CAPTURE" --condition="$ID" --start="$START" --end="$END" --mode=continue --scope=participants --cap="$CAP"
uv run python -m scripts.pit455.replay --folder="$CAPTURE" --condition="$TARGET" --start="$START" --end="$END"
```

Pilot exits after one or two pages and prints an estimate. Use `--cap=1` for one page. If the
first attempt yielded no usable page, one additional pilot attempt is available, subject to
a provider wait. After any usable page, use offline estimate and a separate continuation.
The forecast extrapolates the target account count across the six markets. For a terminal
one-page target pilot, budget 12 one-page market walks plus 1.2 requests for each projected
market-account history, rounded up, plus up to five catalog attempts. The catalog component
of the resumed estimate is the number actually spent.

| Accounts seen on the target | Projected histories across six markets | Trades only | With all five list attempts |
| ---: | ---: | ---: | ---: |
| 40 | 240 | 300 | 305 |
| 61 | 366 | 452 | 457 |
| 150 | 900 | 1092 | 1097 |

A nonterminal pilot has no total and can cost more. The current trade approval requires a
stop for owner review if the estimate exceeds 300. Before any such continuation the owner
must separately approve the pre-registered partial protocol within the same cap. Complete
the participant and taker walks for all six conditions first. If the 300 is exhausted before
those walks finish, record coverage and the stop and issue no comparative scores.

To use the remaining budget for wallet histories, use one `--scope=wallets` continuation with
the target condition. The command creates one queue across all six markets. Order by SHA-256
of UTF-8 `PIT #455 wallet history order v1:` plus the lowercase wallet address and then by
address and cutoff second. Use each market-account's first study fill as its cutoff. Reuse an
identical wallet/cutoff query. Each history gets up to three saved pages before advancing.
Resume the same prefix at the next unsaved cursor. The hash order is independent of observed
size, price, scores and market assignment. Variable page cost and API coverage still limit
the sample. A stopped history stays unknown unless terminal and matched. Report known and
unknown coverage by market, including histories with missing or incomplete records. Interpret all wallet-based
counts in the context of observed coverage.

Each invocation supplies an additional cap within the remaining budget. The ledger records
approval, seal and limits and charges each attempt before sending. It refuses to open when
fewer attempts remain recorded than pages on disk. Keep the single fixed directory and ledger
on one collection machine. Never delete or restore them from an earlier copy. Record the
running total on #455 after each command, including failures, before proceeding. A different
machine or Unix account would have a separate count. Requests are serial, at least two
seconds apart, with the same connection/read configuration and overall deadline ([#484]).
Provider waits survive restarts. No redirects or automatic retries.

To inspect the count after a failed command, open `requests.sqlite3` read-only and run
`SELECT COUNT(*) FROM attempts`.

## Provider terms and preflight

The [global Terms of Use][terms], effective August 11, 2026, §4.2 prohibits tools that
“scrape or otherwise remove data” and manual monitoring or copying “without our prior
written consent”. That section restricts access and commercial distribution to specified
capital-market clients and distributors, subject to written agreement. The license section
describes permission “to use, copy, and distribute in connection with such use” the site,
interfaces and features, subject to the terms.

Before any request, record the owner’s catalog approval and numeric tag, the provider’s
written collection and retention permission and retention period, and the required CI and
merged pre-registration. Before trades, the selected catalog and resulting seal must be on
upstream main. Before partial continuation above the forecast limit, record the separate
owner decision. Keep captures out of Git. The tests use invented data only. Linked decisions
in [#437], [#438], [#443], [#325] and [#305] require real evidence. See [#487] and [#459].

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

[approval]: https://github.com/pselamy/polymarket-insider-tracker/issues/455#issuecomment-8239268863
[seal]: 455-market-seal.json
[CBS News]: https://www.cbsnews.com/news/cuba-us-strike-respond-forcefully-further-strikes/
[trade API]: https://docs.polymarket.com/api-reference/feeds/list-trades
[markets]: https://docs.polymarket.com/market-data/discover-markets
[event page size]: https://github.com/geenes/polymarket-clob-api-guide/blob/main/API_REFERENCE.md#get-eventskeyset
[market details]: https://docs.polymarket.com/market-data/market-details
[terms]: https://polymarket.com/tos
[group spec]: ../contracts/455-group-signal.md
[#484]: https://github.com/pselamy/polymarket-insider-tracker/issues/484
[#487]: https://github.com/pselamy/polymarket-insider-tracker/issues/487
[#459]: https://github.com/pselamy/polymarket-insider-tracker/issues/459
[#325]: https://github.com/pselamy/polymarket-insider-tracker/issues/325
[#305]: https://github.com/pselamy/polymarket-insider-tracker/issues/305
[#437]: https://github.com/pselamy/polymarket-insider-tracker/issues/437
[#438]: https://github.com/pselamy/polymarket-insider-tracker/issues/438
[#443]: https://github.com/pselamy/polymarket-insider-tracker/issues/443
[Harbor]: https://github.com/laude-institute/harbor
[owner’s evaluation proposal]: https://github.com/pselamy/polymarket-insider-tracker/issues/455#issuecomment-8237896794
