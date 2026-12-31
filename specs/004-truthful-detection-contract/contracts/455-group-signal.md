# Research specification for groups of new trading addresses

This proposal serves [#455](https://github.com/pselamy/polymarket-insider-tracker/issues/455).
“New” means a proxy address whose first observed trade on Polymarket was no more than 48
hours earlier, under the [replay’s coverage rules](../evidence/455-replay-plan.md). The 48-hour
limit matches the individual detector’s age horizon for comparison. Missing histories remain
unknown and are counted separately. Evaluate below-minimum trades only when their address
histories fit the approved shared budget, and use the sealed outcome-token mapping.

For a binary market, group by condition and directional side. BUY Yes and SELL No point
toward Yes. BUY No and SELL Yes point toward No. Calculate each newly trading address’s net
notional in that direction after subtracting its opposing rows in the same window. Require a
strictly positive net to count an address. Use valid observed participant fills, deduplicated
per participant, so one address can count once in a window. Skip unresolved outcome mappings
and expose their count. When opposite rows have different prices, netting cash notionals is
an approximation of direction and should be checked against net exposure in shares.

Evaluate whole-second batches over a sliding **60-minute** window ending at that second,
including both endpoints, within the study interval. Judge freshness and expiry at the window
end. Count at least **10** distinct newly trading addresses with at least
**$2,500 total positive net notional**, with **no per-address notional minimum**. The source in #455 says 43 accounts bet within an hour of being opened. It does
not put those accounts in a common one-hour window. The window, account count, and notional
cutoff were drawn from this same case. Cuba alone provides no independent test of the rule. Report the first
crossing and one episode until the condition clears, then let a later crossing open a new
episode. Document coverage and apply the comparison limit in the replay plan before considering
a production threshold.

One person using many addresses can clear the count and aggregate minimum. Synchronized
funding, common counterparties, or repeated co-movement across otherwise unrelated markets
could support follow-up analysis if independently available. A public news event can also send
many new participants to the same side. Compare the cluster onset with independently
timestamped public news and participation by established addresses. A public feed may yield
the same pattern in both cases. Address count does not establish person count, common
control, intent, or access to nonpublic information. Suspicious timing is not proof.

The former [SniperDetector](https://github.com/pselamy/polymarket-insider-tracker/pull/255)
clustered repeated early entries relative to market creation across markets. This rule
addresses a single directional burst and is evaluated only in the offline replay.
