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

Use a catalog frozen as of the start of the study window. The catalog curator applies the nominal
market rules without exposure to replay outcomes. The candidate universe is other binary markets
on whether a named state carries out a kinetic military action by a fixed deadline. Exclude every
other US–Cuba market and any sibling from the target's event. Require the same protocol version,
prior-24-hour USD turnover between 0.5× and 2× the target's and a scheduled deadline within
24 hours of the target's. Select the five nearest by absolute log turnover ratio and break ties
by ascending lowercase condition ID. Before reading any trades, commit the source provenance,
target, candidate set and ordered five selections in the [market seal][seal]. Record each
condition ID, question, event slug, protocol version, US–Cuba classification, deadline in UTC,
turnover as a decimal string and the Yes/No token mapping. Each selected entry also includes its condition ID and one
of three blinded labels. An independent reviewer using timestamped public sources, blinded to
scores and trade data, labels each control `no_identified_event`, `independent_event`, or
`insufficient_evidence`. Keep all labels even when they prevent the five-market nuisance
comparison. Use the same calendar observation window and replay method for every market.

**Can the current approval supply the catalog? No.** The [documented trades feed][trade API] is
a cursor walk over fills. It does not expose a complete candidate universe, questions, scheduled
deadlines, or historical catalog turnover. A condition walk already requires its ID. Reading
unfiltered trades to discover IDs would read study data before sealing and still leave fields
missing. The repository's [Gamma receipt][gamma receipt] documents field shape from a separate
December 18 sample. It has no usable December 21 snapshot. A current rolling turnover field from
Gamma also cannot reproduce that snapshot.

**Separate yes-or-no request for market metadata.** Allow one anonymous GET attempt to
`gamma-api.polymarket.com/events/keyset` with
`limit=100&order=id&ascending=true&tag_slug=geopolitics&closed=any&end_date_min=2026-12-30T00:00:00Z&end_date_max=2027-01-02T00:00:00Z&version=v1&version=v2`,
without retries, redirects, or cursor follow-up. Read event identity and nested-market condition
IDs, questions, scheduled dates, protocol and Yes/No token mapping. A fixed projection drops
lifecycle state, results, current and cumulative turnover, prices and other trading fields before a
chooser sees the list. The chooser receives the projection sorted by condition ID and independently
archived turnover for the registered snapshot. Stop if the page is incomplete, the target or five
controls cannot be identified, or the pre-window archive cannot establish turnover and catalog
coverage beyond the event-date and tag filters. No trade pages are part of this metadata request.
See the [keyset documentation][markets] and [provider SDK].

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
more flags in **at least two of five** fully covered, no-identified-event controls exceeds the
study nuisance limit. Apply the same control count rule to observed group episodes and show
their direction totals, unmapped trade counts, and unknown wallet-age counts. An incomplete
observed group count cannot establish absence. The [group signal][group spec] parameters were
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

Pilot exits after one or two pages and prints an estimate. Use `--cap=1` for one page. It never
switches to a different walk automatically. The estimate repeats offline with `--mode=estimate`,
uses the target participant page count, cursor state, oldest observed day and observed address
density, and extrapolates across six markets. A nonterminal keyset page supplies no total and
the estimated attempt count is not a completeness guarantee. Stop for owner review if no
usable page is available or the estimate exceeds the total approval. To continue, supply a
second command and a cap no larger than the attempts left. Use the same command with
`--scope=volume` and then `--scope=wallets` for each sealed condition. The local ledger binds
the approval and seal, charges each physical attempt before sending, and retains provider
`Retry-After` across invocations. Keep the single fixed directory and its ledger on one collection machine. Requests
are spaced serially and use the same connection/read configuration and overall deadline
([#484]). There are no redirects or automatic retries.

The [global Terms of Use][terms] limit automated extraction and redistribution. Confirm
permission for collection and local retention before recording real responses, including the
approved retention period. The owner's request limit does not establish retention or
publication rights. Keep approved capture data out of Git. The tests use invented data only.
The decisions in [#437], [#438], [#443], [#325] and [#305] require real evidence. The
[pre-registration safeguards][#487] and [comparison requirement][#459] remain distinct from
approval to acquire a catalog.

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
[provider SDK]: https://github.com/Polymarket/py-sdk/blob/main/src/polymarket/clients/async_secure.py
[gamma receipt]: t018-gamma-schema-receipt.md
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
