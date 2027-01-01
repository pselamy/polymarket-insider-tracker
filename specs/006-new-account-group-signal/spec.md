# Feature Specification: New Accounts Trading Toward the Same Side of One Market

**Feature Branch**: `006-new-account-group-signal`

**Created**: 2026-12-31

**Status**: Draft for owner review. Research only: this specification changes no score, threshold,
alert, setting or stored record, and merging it approves none.

**Input**: Issue [#460]: "Specify a bounded signal for distinct new accounts taking the same side of
one market within a short window." Backlog story `S7.3`, under the missed case in [#455].

## The rule

The group condition is met when, within 60 minutes, at least 10 different new accounts each have net
trading toward the same side of the same market, and that net trading adds up to at least $2,500.
There is no minimum for a single account, and an account of unknown age is never counted as new.

**What "net trading" means.** It is signed trade dollars: trades toward a side minus trades away
from it, within the window. It is a flow, not a holding. An account that only sells Yes trades
toward No, even if it is closing an old position and ends with nothing. So the rule can count exits.
It does not show an open position or fresh money.

**One place for the definitions.** The exact calculation and its numbers are proposed for
pre-registration in [#475], which is still being revised, in
`specs/004-truthful-detection-contract/contracts/455-group-signal.md` ("the contract"). The study
interval, comparison markets and nuisance limit are in
`specs/004-truthful-detection-contract/evidence/455-replay-plan.md` ("the replay plan"). This
specification explains and bounds them. If the texts differ, those two files win and this one is
corrected. It stays a draft until they are on `main`. This text was last checked against [#475] at
commit `95a23d9f1bf36fbb94e25bc3d0094a26d8f4afc1`.

## Why Cuba cannot prove this rule

The rule was written after reading about the bets before the US strike on Cuba on December 28, 2026.
The window, account count and total are treated here as drawn from that report. A rule made from a
case fits that case. **If the condition is met on the Cuba market, that proves nothing about the
rule.** Only the opposite result is informative: a rule that misses the case it was drawn from is
not worth pursuing. A miss means a case miss as defined in FR-013b; "undetermined" is not a miss.
Evidence in favor can come only from other markets, chosen before their trades are read.

The source says that 43 of 61 accounts bet within an hour of being opened. It does not say that they
bet within the same hour, so whether the condition is met there is an open question.

## Numbers named before any data is read

No replay trade page has been read. These settings count as named in advance only if this file is on
`main` before the first trade page is requested. Otherwise the sensitivity table must be labelled
"chosen after collection began".

| Number | Registered setting (copied from the contract) | Sensitivity settings (added here) |
|---|---|---|
| Age limit for "new" | 48 hours | 24 hours; 168 hours |
| Window | 60 minutes | 30 minutes; 120 minutes |
| Minimum distinct new accounts | 10 | 5; 20 |
| Minimum group total | $2,500 | $1,000; $5,000 |
| Minimum for a single account | none | none |

The registered setting is the only one in the first replay report, and the only one the nuisance
limit judges. The eight sensitivity settings change one number at a time and keep the other three.
They run later, offline, on the same recordings, and appear together in a separate table marked
"descriptive". They show how fragile the result is. They cannot rescue a failed result, and the best
of them cannot be adopted on the same data: each further attempt makes it more likely that one
looks good by chance. Any other number needs a new pre-registration and markets not yet read.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - See a group that single-trade checks miss (Priority: P1)

As a researcher, I can see when many new accounts took one side of a market within a short time,
even if each of them bet too little for the existing checks.

**Why this priority**: The reported case averages about $280 per account. The wallet check starts at
$1,000 per trade, and no existing signal looks at accounts together.

**Independent Test**: Run invented trades with known answers through the offline evaluation.

**Acceptance Scenarios** (registered setting; new accounts have a known age inside the limit; the
window is in the decision period, its coverage is complete, and no other account is present):

1. **Given** 10 new accounts that each buy $250 of Yes within 60 minutes, **When** the window is
   evaluated, **Then** the condition is met once for Yes.
2. **Given** 9 new accounts with $5,000 in total, **When** evaluated, **Then** it is not met.
3. **Given** 10 new accounts with $2,499.99 in total, **When** evaluated, **Then** it is not met.
4. **Given** 5 new accounts net on Yes and 5 net on No, **When** evaluated, **Then** it is not met
   for either side.
5. **Given** 5 new accounts in each of two markets, **When** evaluated, **Then** it is not met in
   either market, even if the markets concern the same event.
6. **Given** one new account with 10 trades on Yes, **When** evaluated, **Then** it counts as one
   account.
7. **Given** 10 new accounts that each sell $250 of Yes bought before the window and end with
   nothing, **When** evaluated, **Then** the condition is met for No, and the report calls it net
   trading, not a position.
8. **Given** scenario 1 with one trade that appears again on a later page, identical in every field
   of FR-008, **When** evaluated, **Then** the total is still $2,500.
9. **Given** scenario 1 where one account's $250 is two different trades in one transaction,
   **When** evaluated, **Then** both trades count.
10. **Given** a first trade at second 0 and a last trade at second 3,600, **When** the window ending
    at second 3,600 is evaluated, **Then** both are in it. With the last trade at second 3,601, no
    window holds both.

---

### User Story 2 - See what could not be known (Priority: P1)

As a researcher, I can tell "there was no group" from "the data cannot say".

**Why this priority**: Wallet histories can be missing or cut short. Silence read as "nothing there"
would hide a missed case.

**Independent Test**: Remove the histories of some invented accounts and check the three answers.

**Acceptance Scenarios**:

1. **Given** 9 new accounts and 1 of unknown age, together above the total, **When** evaluated,
   **Then** the answer is "undetermined".
2. **Given** 10 new accounts above the total, 3 of unknown age and complete coverage, **When**
   evaluated, **Then** the answer is "met" with a count of 10, and the 3 are shown beside it.
3. **Given** 3 new accounts, 2 of unknown age and complete coverage, **When** evaluated, **Then**
   the answer is "not met".
4. **Given** 10 new accounts that each buy $250 of Yes and one unmapped $251 sale by one of them,
   **When** evaluated, **Then** an observed crossing is shown and the answer is "undetermined".
5. **Given** a crossing in the first 60 minutes of the study interval that clears before the
   decision period starts, **When** the market is judged, **Then** the crossing is shown and does
   not decide the answer.
6. **Given** the same recording with its pages read in another order, or read again after an
   interruption, **When** evaluated, **Then** episodes and answers are identical.

---

### User Story 3 - Judge the rule by its nuisance hits (Priority: P1)

As the owner, I can compare the case with ordinary markets and with two offline stand-ins for
today's detector before deciding whether this signal may ever affect an alert.

**Why this priority**: A rule that also fires on ordinary markets is noise. "Nuisance hit" is used
here for what [#460] calls a false alarm: nobody has checked what happened in those markets.

**Independent Test**: Produce the report from invented recordings of one case and five comparison
markets.

**Acceptance Scenarios**:

1. **Given** complete recordings, **When** the report is made, **Then** the case and every
   comparison market have the same columns, including markets where nothing fired.
2. **Given** five comparison markets, two of them with the answer "met", **When** the later limit is
   applied, **Then** the rule exceeds the nuisance limit.
3. **Given** five comparison markets, none met and one undetermined, **When** the later limit is
   applied, **Then** the result is "inconclusive", not a pass.
4. **Given** four comparison markets, or a fifth without the label `comparison`, **When** the limit
   is applied, **Then** the result is "insufficient controls".
5. **Given** a comparison market with one met and one undetermined window, **When** markets are
   counted, **Then** it is met and counts as a nuisance hit.
6. **Given** a market where the group answer is undetermined, **When** the baseline table is made,
   **Then** the market appears as undetermined and not as "neither".
7. **Given** a group total of $2,500 with $2,400 from one account, **When** the comparison is made,
   **Then** it shows a largest share of 96%.
8. **Given** a registered setting that exceeds the limit and a sensitivity setting that does not,
   **When** the sensitivity table is made, **Then** the verdict stays "exceeds the limit".
9. **Given** two comparison markets with observed crossings that both contain an unmapped trade,
   **When** the later limit is applied, **Then** the rule does not exceed the limit on them; the
   result is "inconclusive".
10. **Given** a cut of 0.450 used for both stand-ins, and a trade by an account of unknown age whose
    size-only score is 0.450, **When** the descriptive table is made, **Then** the market is flagged
    in both. At 0.780 the wallet-proxy comparison is undetermined if the same trade is at least
    $1,000 and would reach 0.780 with a new account.
11. **Given** a case whose only crossing comes after the event, **When** case hits are counted,
    **Then** it is shown and is not a hit.
12. **Given** a held-out set with one known answer of "not met" and 299 undetermined markets,
    **When** the recommended pass rule is applied, **Then** the result is not a pass.

### Edge Cases

- **Both sides**: an account that buys Yes and No counts only on the side where its net is above
  zero. If the two cancel out, it counts on neither.
- **Selling**: selling No points toward Yes. A new account closing a Yes position therefore counts
  toward No.
- **Round trip**: buying 100 Yes shares at $0.60 and selling them at $0.50 leaves $10 of net trading
  toward Yes and no shares.
- **Tiny bets**: nine accounts with a few cents and one with $2,500 meet the condition. This follows
  from having no minimum per account. The later comparison shows the largest account's share.
- **Ageing**: an account that passes the age limit while the window moves stops counting.
- **Long bursts**: a condition that stays met is one episode. It must clear before another can
  start.
- **Same second**: all trades of one second are added, and all trades leaving the window are
  removed, before that second is judged. A buy and an opposite sale in one second cannot cause a
  crossing between them.
- **Both sides busy**: Yes and No can each meet the condition in the same window, as two episodes.

## Requirements *(mandatory)*

### Functional Requirements

**Who counts as new**

- **FR-001**: An account MUST be a public proxy address, compared without regard to letter case. It
  is not a person, and the text shown to a reader MUST NOT call it one.
- **FR-002**: "New" MUST mean that the account's first observed Polymarket trade is no older than
  the age limit at the end of the window. This stands in for the opening date, which the trade data
  does not contain. It MUST be named as trade-history age, never as account age or on-chain age.
- **FR-003**: Age MUST have three answers: new, not new, unknown. A missing, unmatched or cut-short
  history is unknown. Unknown MUST NOT be counted as new or treated as not new. The number of
  unknown-age accounts MUST be shown beside every result.
- **FR-004**: Every window MUST carry two separate results.
  - **Observed crossing**: yes or no. The known new accounts satisfy the rule on the trades that
    were recorded and mapped. This is what the first report in [#475] counts.
  - **Answer**: "met", "not met" or "undetermined". "Met": there is an observed crossing and the
    window has complete coverage. "Not met": the coverage is complete, and the rule would stay unmet
    even if every unknown-age account were new. "Undetermined": everything else.

  Unknown ages cannot undo "met": another new account can only add to a side's count and total. A
  missing or unmapped trade can undo it, so it prevents that answer.
- **FR-004a**: A window has complete coverage only if all of these hold:
  1. Both walks of its market (all participants, and takers only) reached the last page.
  2. Neither walk contains a malformed row. A malformed row has no reliable time, so it affects
     every window of the market.
  3. Each walk contains a valid trade from before the study interval. Otherwise the start of the
     interval may be cut off, and the market stays undetermined unless other evidence is agreed
     before collection.
  4. Every trade in the window maps to Yes or No in the sealed token mapping.

  This covers the trades the source serves. The last page cannot prove that the source kept every
  trade or returned very small ones. Every published answer MUST say "on the trades the source
  serves".
- **FR-004b**: A market's answer MUST use only windows in the decision period (FR-007b). It is met
  if any window is met; otherwise undetermined if any window is undetermined; otherwise not met.
  Observed crossings are always shown, whatever the answer.

**What counts as together**

- **FR-005**: Trades MUST be grouped by one market **and** one side. The same side in two markets,
  or two sides of one market, MUST NOT be added together.
- **FR-006**: In a two-outcome market, buying Yes or selling No points toward Yes; buying No or
  selling Yes points toward No. Markets without a known Yes/No mapping are out of scope.
- **FR-007**: The window MUST slide by whole seconds and include both ends, as in the contract. Only
  trades at or before the end of the window may be used.
- **FR-007a**: The clock of the replay is the trade time given by the source, in whole seconds. The
  recordings MUST be complete and frozen before the evaluation starts. All rows are sorted by that
  time first, so a row found on a later page counts in its own second. All changes of one second are
  applied together before it is judged. Reading the same recordings again, in any page order or
  after an interruption, MUST give the same result.
- **FR-007b**: As in the contract, only trades inside the study interval enter a window. The
  decision period therefore starts one window length after the start of the interval (01:00:00 UTC
  on December 21 for the registered setting) and ends with the interval. Earlier crossings are shown
  as "observed, first window incomplete". They do not decide an answer. A condition that is still
  met when the decision period starts counts from there.

**How accounts and money are counted**

- **FR-008**: Repeated records of the same trade MUST be removed first. Two rows are the same trade
  only if all eight of these agree: transaction hash, account address (without regard to letter
  case), market condition, outcome token, buy or sell, price, number of shares, and time in seconds.
  Prices and share numbers are compared as numbers, so 0.50 equals 0.5. Rows that agree in all eight
  count once, because the source gives nothing to tell them apart. Names such as the displayed
  outcome are not compared. This is the identity the ingest code already uses. Each account then
  counts at most once per side and window, however many trades it makes.
- **FR-009**: The amount of a trade is its price times its number of shares, in exact decimal
  arithmetic, with a plus sign toward the side and a minus sign away from it. An account MUST count
  only if the sum of its amounts within the window is above zero. The group total is the sum of
  those net amounts over the counted new accounts. Amounts MUST NOT be rounded to cents before the
  comparison: a total of $2,499.999 does not meet $2,500. Reports MUST call the result net trading,
  never a position, holding or new money.
- **FR-010**: The minimum count and minimum total MUST both apply to the group, inclusively. There
  MUST be no minimum for a single account, and the $1,000 per-trade minimum MUST NOT filter its
  input.
- **FR-011**: A run of observed crossings on one side MUST be reported as one episode, at its first
  second. A second without an observed crossing ends the run, also when its answer is undetermined.
  A change of the answer alone, while the crossing continues, does not start a second episode.
  Episodes are never added up to reach a verdict; only markets are.

**How it is compared**

- **FR-012**: The comparison MUST use the comparison markets, labels, interval, time buckets and
  nuisance limit in the replay plan, sealed before any trade is read, with the same rule and
  recordings method for every market.
- **FR-013**: A nuisance hit MUST be counted per market: a comparison market whose answer is "met",
  even if other windows are undetermined. Episodes are shown beside it. Every comparison market MUST
  be listed with its label and answer, and none dropped. The label `comparison` is given
  mechanically. A hit there does not prove that nothing suspicious happened.
- **FR-013a**: There are two results, and they MUST be kept apart.
  - **The first report** follows the replay plan. It counts observed crossings and says whether they
    exceed the limit. It gives no decision for the group rule when an input of any comparison market
    is incomplete, including one unknown age. Its "false" is not a pass.
  - **The later result** uses the three answers. It MUST have exactly five comparison markets with
    the label `comparison`; otherwise it is "insufficient controls". Two or more met exceed the
    limit. The setting passes only if at most one is met and none of the others is undetermined.
    Anything else is "inconclusive", which is not a pass. It is published beside the first report
    and never fills in a decision that the first report withheld.
- **FR-013b**: A case hit is a case market with a "met" window that ends in the "before" time bucket
  of the replay plan. A case miss needs "not met" for every window of the decision period that ends
  in that bucket. Anything else is undetermined. Crossings in the "uncertain" and "after" buckets
  are shown and are never hits.
- **FR-014**: Results MUST show the number of markets as well as the rate, and the first crossing
  relative to the event in the replay plan's coarse time buckets.
- **FR-015**: After the first report, a baseline table MUST compare the group answer with two
  offline stand-ins. Neither is the live detector, and the table MUST use these names:

  | Name | What it is | Research threshold |
  |---|---|---|
  | Offline size-only comparison | The default score, with the size signal rebuilt from recorded taker volume | 0.450 |
  | Trade-history wallet-proxy comparison | The same, plus an experimental wallet term based on trade-history age | 0.780 |

  Not available to either: the Polygon transaction count at the time of the trade, the date an
  account was opened, order-book depth, funding, and the market metadata of that time. The live
  alert threshold of 0.800 is shown for context only, because neither can reach it. Every other
  cut from the replay plan goes in a separate table marked "descriptive".
- **FR-015a**: For each stand-in and threshold, a market's answer MUST be found in this order, over
  the same decision period as the group answer:
  1. Undetermined, if either walk is incomplete or has a malformed row, or if the taker walk has no
     valid trade from more than 24 hours before the interval. The size signal needs that volume.
  2. Flagged, if a trade reaches the threshold with the inputs that are known. A size-only score
     that reaches it is enough, even when the account's age is unknown. The highest size-only score
     is 0.450, so this matters only for cuts up to that value.
  3. Undetermined, if a trade of unknown age would reach the threshold if its account were new. This
     can happen only in the wallet-proxy comparison and only for trades of at least $1,000.
  4. Not flagged.

  The first report in [#475] may keep its narrower counts, which leave out unknown ages.
- **FR-015b**: The table MUST place each market with two known answers in one of four cells: group
  condition only, stand-in only, both, or neither. A market with an undetermined answer from either
  MUST appear in a separate undetermined row. "Group condition only" means that the offline stand-in
  did not flag the market. It MUST NOT be described as something the live detector missed.
- **FR-016**: The later comparison MUST show the largest account's share of each group total.
- **FR-016a**: The sensitivity table MUST show every setting named above, including those that fail,
  and MUST NOT change the verdict on the registered setting.
- **FR-017**: Every input MUST be limited to trades dated at or before the second being judged.
  Later prices, the market's result and later identity reports MUST NOT be used. The recordings do
  not say when a trade became visible. A crossing time MUST be described as a time in the recorded
  trades, never as the time at which a live system would have noticed it.
- **FR-018**: Published results MUST follow the replay plan's limits: aggregates, coarse times and
  shortened addresses. They MUST say that suspicious timing is not proof.
- **FR-018a**: No held-out trade may be requested before the pass rule for held-out markets is
  sealed on `main` (see "The pass rule for held-out markets").

**What stays unchanged**

- **FR-019**: The signal MUST NOT affect a score, signal count, threshold, alert, stored assessment
  or public capability claim until the owner has approved the sentence below with every blank filled
  in.

### Key Entities

- **Account**: one public proxy address, with a trade-history age that may be unknown.
- **Group window**: one market, one side and one time span, with its counted accounts, total,
  unknown-age accounts, unmapped trades, observed crossing and answer.
- **Episode**: an unbroken run of observed crossings, reported at its first second.
- **Comparison market**: a market drawn mechanically before its trades are read. Nobody has checked
  what happened in it.

## What the signal cannot tell

- **One person or many.** One person with ten wallets looks exactly like ten people. The count is of
  addresses. Shared funding could be a reason to look further, but it is not part of this rule.
- **A leak or the news.** A public report also sends many new accounts to one side. The rule sees
  the crowd, not its reason.
- **Intent or inside information.** Neither can be read from public trades.
- **A new account or a new trader.** An old, unused account making its first trade looks new. An
  insider using an account with old trades is not counted.
- **A slow or scattered group.** Accounts spread over days, or over related markets, are missed.
- **A position or fresh money.** Net trading can come from closing old positions. A measure of open
  positions would be a different rule.
- **Exact direction when prices differ.** Subtracting dollars is an approximation, as the contract
  says. The later offline work should check it against the net number of shares.
- **Trades the source does not return.** The replay plan notes limits on retention and minimum size.
  Very small bets, the ones this rule is meant to include, may be missing. A history cut off at the
  source can also make an old account look new.

## What the comparison can and cannot show

The comparison runs the registered rule on the case and five comparison markets. Nuisance hits in
two or more of the five exceed the limit and end this setting.

Passing is weak evidence. With no hit in five markets, the true share of markets like these that
fire could still be about 45%; with one, about 66% (upper ends of one-sided 95% intervals, treating
the markets as independent). The five share a topic tag and a similar end date with the case. They
can differ greatly in size and are not a sample of all ordinary markets. Five markets can reject a
noisy rule; they cannot show that it is quiet. That needs the standing evaluation in the replay
plan: other reported cases, many more ordinary markets, and whole cases kept unseen until the end.

## The pass rule for held-out markets

This rule is separate from the first replay and its limit of two in five. The owner decides it. It
MUST be written down and merged before the first held-out trade is requested, and it applies to one
setting, once. A second attempt needs markets that nobody has read.

| To be fixed | Recommendation |
|---|---|
| Which markets are eligible | Mechanical draw before trades are read, at most one market per event. The Cuba case and the five comparison markets are excluded. |
| When a case counts as a hit | FR-013b, with the event time and its uncertainty taken from a source and sealed for each case. If the news was public earlier, that earlier time is used. |
| When an ordinary market counts as a hit | Any "met" window, at any time in its decision period. |
| Undetermined markets | An undetermined ordinary market counts as a nuisance hit. An undetermined case counts as a miss. |
| Fewest markets | 300 ordinary markets with a known answer and 5 cases with a known answer. With fewer, the result is "not enough data", which is not a pass. |
| Highest nuisance rate | 10 per 1,000. The upper end of the one-sided 95% interval must not exceed it, not only the observed rate. |
| Lowest case performance | Hits in more than half of all sealed cases. |

What these numbers mean: 300 ordinary markets with no hit just pass (upper end 0.99%). One hit needs
at least 473 markets. Three hits in five cases is still weak evidence: the true share could be as
low as about 19% (lower end of a one-sided 95% interval).

## What the owner would have to approve

Nothing in this specification needs a decision about scoring now. Before the signal scores, this
sentence has to be put to the owner and answered "yes":

> "Do you approve that the new-account group signal, exactly as defined in the contract at commit
> [commit], adds [effect on the score] to live scoring from version [version], knowing that on
> held-out markets it fired in [x] of [n] ordinary markets, with [u] undetermined, and in [y] of [m]
> reported cases before the event, with [v] undetermined, under the pass rule sealed at commit
> [commit], that it counts net trading, which includes closing old positions, that it uses
> trade-history age while the wallet qualification gate T027 is [passed / not passed], and that it
> cannot tell one person with many wallets, or a reaction to public news, from a leak?"

A blank that cannot be filled means that the question is not ready. The Cuba case is not among the
[m] cases. If T027 has not passed, a "yes" is also an explicit exception to `FR-007c` in
[slice 004](../004-truthful-detection-contract/spec.md), which keeps new-wallet evidence out of the
score until then. A "yes" permits a separate plan, tests and a versioned evidence format. It is not
itself the change. Passing T027 shows only what the Polygon transaction count measures. Live use of
trade-history age still needs its own source check and approval.

## Open for the owner

1. **Pass rule for held-out markets.** Decide every row of the table above before any held-out trade
   is requested. This includes the highest acceptable nuisance rate. Reports show both the rate
   among markets with a known answer, [x] divided by ([n] minus [u]), and the replay plan's rate
   over all evaluated markets.
2. **Relation to T027.** Recommendation: wait for it to pass instead of making an exception.
3. **Net trading or new positions.** Recommendation: keep net trading, as in the contract. If only
   newly opened positions should count, that is a different rule. It has to be sealed before data is
   collected for it.
4. **Market list.** The replay plan asks for a separate approval of up to five list requests and for
   the topic tag, inside the same limit of 300.
5. **Permission to collect and keep the data.** The replay plan asks for the provider's written
   permission and a retention period. This is a separate decision from the market list.
6. **Partial wallet histories.** If the estimate after the pilot is above 300, the replay plan needs
   a separate approval before it continues with only part of the histories.

The approval of up to 300 requests recorded in [#455] covers the first replay. Its histories may not
cover every small account; those accounts stay unknown. The first report then gives no decision for
the group rule. This specification asks for no more requests.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Two reviewers given the same invented trades and the contract reach the same observed
  crossing and the same answer (met, not met, undetermined) in every acceptance scenario.
- **SC-002**: The report shows the case and all five comparison markets, each with unknown-age and
  unmapped counts, and omits none because of its result.
- **SC-003**: For every market, a reader can see whether the group condition, each offline stand-in,
  both or neither fired, or that the answer is undetermined.
- **SC-004**: Scores, alerts and stored assessments are identical before and after the research
  work.
- **SC-005**: No published result presents the Cuba case as evidence that the rule works.

## Assumptions

- [#475] supplies the contract, the replay plan and the offline replay. The three-answer result, the
  baseline table, the largest-account share and the sensitivity table are later offline work on the
  same recordings, planned after this specification is approved.
- The offline work is tested with invented trades for every scenario above, and for the 48-hour
  limit and the next second. Its report names the commit of the registered numbers, so a later
  change of a live default cannot change this study.
- Running continuously would need a trade history for each small account. Its request cost is
  unknown. Before any plan for live use, a separate issue has to limit stored trades, active markets
  and requests per account, and say what happens after a restart or a gap.
- The removed sniper clustering is not revived. It looked for accounts that repeatedly entered
  markets early; this looks at one burst in one market.
- Gap entry `G-028a`, extended by [#475], covers the case study. This draft adds no second entry.

[#455]: https://github.com/pselamy/polymarket-insider-tracker/issues/455
[#460]: https://github.com/pselamy/polymarket-insider-tracker/issues/460
[#475]: https://github.com/pselamy/polymarket-insider-tracker/pull/475
