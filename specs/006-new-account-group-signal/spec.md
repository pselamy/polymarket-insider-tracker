# Feature Specification: New Accounts Taking the Same Side of One Market

**Feature Branch**: `006-new-account-group-signal`

**Created**: 2026-12-31

**Status**: Draft for owner review. Research only: this specification changes no score, threshold,
alert, setting or stored record, and merging it approves none.

**Input**: Issue [#460]: "Specify a bounded signal for distinct new accounts taking the same side of
one market within a short window." Backlog story `S7.3`, under the missed case in [#455].

## The rule

The group condition is met when, within 60 minutes, at least 10 different new accounts each end up
net on the same side of the same market, and together they put at least $2,500 there. There is no
minimum for a single account, and an account of unknown age is never counted as new.

**One place for the definitions.** The exact calculation and its numbers are proposed for
pre-registration in [#475], which is still being revised, in
`specs/004-truthful-detection-contract/contracts/455-group-signal.md` ("the contract"). The study
interval, comparison markets and nuisance limit are in
`specs/004-truthful-detection-contract/evidence/455-replay-plan.md` ("the replay plan"). This
specification explains and bounds them. If the texts differ, those two files win and this one is
corrected. It stays a draft until they are on `main`.

## Why Cuba cannot prove this rule

The rule was written after reading about the bets before the US strike on Cuba on December 28, 2026.
The window, account count and total are treated here as drawn from that report. A rule made from a
case fits that case. **If the condition is met on the Cuba market, that proves nothing about the
rule.** Only the opposite result is informative: a rule that misses the case it was drawn from is
not worth pursuing. A miss means "not met" with complete coverage; "undetermined" is not a miss.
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

**Acceptance Scenarios** (registered setting; new accounts have a known age inside the limit; trade
coverage is complete, every trade is mapped and no other account is present):

1. **Given** 10 new accounts that each put $250 on Yes within 60 minutes, **When** the window is
   evaluated, **Then** the condition is met once for Yes.
2. **Given** 9 new accounts with $5,000 in total, **When** evaluated, **Then** it is not met.
3. **Given** 10 new accounts with $2,499.99 in total, **When** evaluated, **Then** it is not met.
4. **Given** 5 new accounts net on Yes and 5 net on No, **When** evaluated, **Then** it is not met
   for either side.
5. **Given** 5 new accounts in each of two markets, **When** evaluated, **Then** it is not met in
   either market, even if the markets concern the same event.
6. **Given** one new account with 10 trades on Yes, **When** evaluated, **Then** it counts as one
   account.

---

### User Story 2 - See what could not be known (Priority: P1)

As a researcher, I can tell "there was no group" from "the data cannot say".

**Why this priority**: Wallet histories can be missing or cut short. Silence read as "nothing there"
would hide a missed case.

**Independent Test**: Remove the histories of some invented accounts and check the three answers.

**Acceptance Scenarios**:

1. **Given** 9 new accounts and 1 of unknown age, together above the total, **When** evaluated,
   **Then** the answer is "undetermined".
2. **Given** 10 new accounts above the total and 3 of unknown age, **When** evaluated, **Then** the
   answer is "met" with a count of 10, and the 3 are shown beside it.
3. **Given** 3 new accounts, 2 of unknown age, complete trade coverage and no unmapped trade,
   **When** evaluated, **Then** the answer is "not met".

---

### User Story 3 - Judge the rule by its false alarms (Priority: P1)

As the owner, I can compare the case with ordinary markets and with today's detector before deciding
whether this signal may ever affect an alert.

**Why this priority**: A rule that also fires on ordinary markets is noise.

**Independent Test**: Produce the report from invented recordings of one case and five controls.

**Acceptance Scenarios**:

1. **Given** complete recordings, **When** the report is made, **Then** the case and every control
   have the same columns, including markets where nothing fired.
2. **Given** five controls with complete trade coverage, all labelled `no_identified_event`, two of
   them met, **When** the limit is applied, **Then** the rule exceeds the nuisance limit.
3. **Given** the same five controls, none met and one undetermined, **When** the limit is applied,
   **Then** the result is "inconclusive", not a pass.
4. **Given** one control with another label, **When** the limit is applied, **Then** the result is
   "insufficient controls".
5. **Given** a control with one met and one undetermined window, **When** markets are counted,
   **Then** it is met and counts as a false alarm.
6. **Given** a market where the group answer is undetermined, **When** the baseline table is made,
   **Then** the market appears as undetermined and not as "neither".
7. **Given** a group total of $2,500 with $2,400 from one account, **When** the comparison is made,
   **Then** it shows a largest share of 96%.
8. **Given** a registered setting that exceeds the limit and a sensitivity setting that does not,
   **When** the sensitivity table is made, **Then** the verdict stays "exceeds the limit".

### Edge Cases

- **Both sides**: an account that buys Yes and No counts only on the side where its net is above
  zero. If the two cancel out, it counts on neither.
- **Selling**: selling No points toward Yes. A new account closing a Yes position therefore looks
  like a bet on No.
- **Tiny bets**: nine accounts with a few cents and one with $2,500 meet the condition. This follows
  from having no minimum per account. The later comparison shows the largest account's share.
- **Ageing**: an account that passes the age limit while the window moves stops counting.
- **Long bursts**: a condition that stays met is one episode. It must clear before another can
  start.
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
- **FR-004**: A window MUST have three answers. "Met": known new accounts satisfy the rule on the
  observed trades. Unmapped or missing trades could reverse this, so they MUST be shown beside it.
  "Undetermined": they do not, but would if every unknown-age account were new, or the window
  contains a trade whose outcome could not be mapped. "Not met": everything else, given complete
  trade coverage. Incomplete trade coverage without a met condition is also undetermined. A market
  is met if any window is met, otherwise undetermined if any window is undetermined, otherwise not
  met.

**What counts as together**

- **FR-005**: Trades MUST be grouped by one market **and** one side. The same side in two markets,
  or two sides of one market, MUST NOT be added together.
- **FR-006**: In a two-outcome market, buying Yes or selling No points toward Yes; buying No or
  selling Yes points toward No. Markets without a known Yes/No mapping are out of scope.
- **FR-007**: The window MUST slide by whole seconds and include both ends, as in the contract. Only
  trades at or before the end of the window may be used.

**How accounts and money are counted**

- **FR-008**: Repeated records of the same participant fill MUST be removed first. Each account then
  counts at most once per side and window, however many trades it makes.
- **FR-009**: An account MUST count only if its net dollars on that side within the window are above
  zero. The group total is the sum of those net amounts over the counted new accounts.
- **FR-010**: The minimum count and minimum total MUST both apply to the group, inclusively. There
  MUST be no minimum for a single account, and the $1,000 per-trade minimum MUST NOT filter its
  input.
- **FR-011**: A run of met windows MUST be reported as one episode, at its first crossing.

**How it is compared**

- **FR-012**: The comparison MUST use the comparison markets, labels, interval, time buckets and
  nuisance limit in the replay plan, sealed before any trade is read, with the same rule and
  recordings method for every market.
- **FR-013**: A false alarm MUST be counted per market: a `no_identified_event` control that is met,
  even if other windows are undetermined. Episodes are shown beside it. Every control MUST be listed
  with its label and answer, and none dropped.
- **FR-013a**: The nuisance limit MUST give a verdict only if all five controls have complete trade
  coverage and are labelled `no_identified_event`; otherwise the result is "insufficient controls".
  Two or more met exceed the limit. The setting passes only if at most one is met and none of the
  others is undetermined. Anything else is "inconclusive", which is not a pass.
  The first report can show only that the limit was exceeded on observed inputs. A "false" there is
  not a pass; that needs the later three-answer result.
- **FR-014**: Results MUST show the number of markets as well as the rate, and the first crossing
  relative to the event in the replay plan's coarse time buckets.
- **FR-015**: After the first report, a baseline table MUST place each market with two known answers
  in one of four cells: group condition only, existing detector only, both, or neither. A market
  with an undetermined answer from either MUST appear in a separate undetermined row. It covers both
  existing postures (shipped default, and wallet signal counted) at the thresholds named in the
  replay plan.
  The existing detector is undetermined in the wallet-counted posture when it has no known flag and
  at least one unknown-age account had a trade that could have been flagged.
- **FR-016**: The later comparison MUST show the largest account's share of each group total.
- **FR-016a**: The sensitivity table MUST show every setting named above, including those that fail,
  and MUST NOT change the verdict on the registered setting.
- **FR-017**: Every input MUST be limited to what was available at that moment. Later prices, the
  market's result and later identity reports MUST NOT be used.
- **FR-018**: Published results MUST follow the replay plan's limits: aggregates, coarse times and
  shortened addresses. They MUST say that suspicious timing is not proof.

**What stays unchanged**

- **FR-019**: The signal MUST NOT affect a score, signal count, threshold, alert, stored assessment
  or public capability claim until the owner has approved the sentence below with every blank filled
  in.

### Key Entities

- **Account**: one public proxy address, with a trade-history age that may be unknown.
- **Group window**: one market, one side and one time span, with its counted accounts, total,
  unknown-age accounts, unmapped trades and answer.
- **Episode**: an unbroken run of met windows, reported at its first crossing.
- **Comparison market**: an ordinary market selected and labelled before its trades are read.

## What the signal cannot tell

- **One person or many.** One person with ten wallets looks exactly like ten people. The count is of
  addresses. Shared funding could be a reason to look further, but it is not part of this rule.
- **A leak or the news.** A public report also sends many new accounts to one side. The rule sees
  the crowd, not its reason. An independent label for news helps when judging a replay, not at the
  moment of the trade.
- **Intent or inside information.** Neither can be read from public trades.
- **A new account or a new trader.** An old, unused account making its first trade looks new. An
  insider using an account with old trades is not counted.
- **A slow or scattered group.** Accounts spread over days, or over related markets, are missed.
- **Exact direction when prices differ.** Subtracting dollars is an approximation, as the contract
  says. The later offline work should check it against the net number of shares.
- **Trades the source does not return.** The replay plan notes limits on retention and minimum size.
  Very small bets, the ones this rule is meant to include, may be missing.

## What the comparison can and cannot show

The comparison runs the registered rule on the case and five matched controls. False alarms in two
or more of the five exceed the nuisance limit and end this setting.

Passing is weak evidence. With no false alarm in five controls, the true share of markets like these
that fire could still be about 45%; with one, about 66% (upper ends of one-sided 95% intervals,
treating the markets as independent). The controls are close matches to the case, not a sample of
all ordinary markets. Five controls can reject a noisy rule; they cannot show that it is quiet. That
needs the standing evaluation in the replay plan: other reported cases, many more ordinary markets,
and whole cases kept unseen until the end. For scale, no false alarm in 300 independent ordinary
markets would put the upper end near 1%, or 10 per 1,000.

## What the owner would have to approve

Nothing in this specification needs a decision about scoring now. Before the signal scores, this
sentence has to be put to the owner and answered "yes":

> "Do you approve that the new-account group signal, exactly as defined in the contract at commit
> [commit], adds [effect on the score] to live scoring from version [version], knowing that on
> held-out markets it fired in [x] of [n] ordinary markets, with [u] undetermined, and in [y] of [m]
> reported cases, with [v] undetermined, that it uses trade-history age while the wallet
> qualification gate T027 is [passed / not passed], and that it cannot tell one person with many
> wallets, or a reaction to public news, from a leak?"

A blank that cannot be filled means that the question is not ready. The Cuba case is not among the
[m] cases. If T027 has not passed, a "yes" is also an explicit exception to `FR-007c` in
[slice 004](../004-truthful-detection-contract/spec.md), which keeps new-wallet evidence out of the
score until then. A "yes" permits a separate plan, tests and a versioned evidence format. It is not
itself the change.

## Open for the owner

1. **Highest acceptable false-alarm rate** on held-out ordinary markets. Recommendation: fix it
   before the standing evaluation, at no more than 10 per 1,000 markets with a known answer, with
   undetermined markets reported beside it. This rate is [x] divided by ([n] minus [u]) in the
   sentence above. The replay plan's rate divides by all evaluated markets, so show both.
2. **Relation to T027.** Recommendation: wait for it to pass instead of making an exception.
3. **Market list and data storage.** The replay plan asks separately for one request for market
   metadata and for permission to keep recordings. The comparison cannot start without both.

The approval of up to 300 requests recorded in [#455] covers the first replay. Its histories may not
cover every small account; those accounts stay unknown. This specification asks for no more
requests.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Two reviewers given the same invented trades and the contract reach the same answer
  (met, not met, undetermined) in every acceptance scenario.
- **SC-002**: The report shows the case and all five controls, each with unknown-age and unmapped
  counts, and omits none because of its result.
- **SC-003**: For every market, a reader can see whether the group condition, the existing detector,
  both or neither fired, or that the answer is undetermined.
- **SC-004**: Scores, alerts and stored assessments are identical before and after the research
  work.
- **SC-005**: No published result presents the Cuba case as evidence that the rule works.

## Assumptions

- [#475] supplies the contract, the replay plan and the offline replay. The three-answer result, the
  baseline table, the largest-account share and the sensitivity table are later offline work on the
  same recordings, planned after this specification is approved.
- Running continuously would need a trade history for each small account. Its request cost is
  unknown and has to be measured before any plan for live use.
- The removed sniper clustering is not revived. It looked for accounts that repeatedly entered
  markets early; this looks at one burst in one market.
- Gap entry `G-028a`, extended by [#475], covers the case study. This draft adds no second entry.

[#455]: https://github.com/pselamy/polymarket-insider-tracker/issues/455
[#460]: https://github.com/pselamy/polymarket-insider-tracker/issues/460
[#475]: https://github.com/pselamy/polymarket-insider-tracker/pull/475
