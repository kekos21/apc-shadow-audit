# APC ENGINEERING CONSTITUTION
Mandatory Engineering and Quantitative Research Rules

PROJECT:
tradingai-app / feat/apc-tg-shadow

STATUS:
Roadmap APC v1.2.1 -> v1.3.3 approved with mandatory
engineering amendments.

CURRENT OPERATING MODE:
STRICT SHADOW ONLY.

====================================================
RULE 01 — PRIMARY OBJECTIVE
====================================================

The primary objective of APC development is not to
maximize trade count, win rate, historical profit,
or the number of implemented features.

The primary objective is to determine whether a
reproducible, statistically robust, positive net
expectancy exists after realistic execution costs,
portfolio constraints and market uncertainty.

Correctness before profitability.
Observability before optimization.
Execution integrity before scaling.
Capital preservation before return.

====================================================
RULE 02 — NO UNVERIFIED ROOT CAUSES
====================================================

Every discovered issue must have one status:

HYPOTHESIS
CODE_CONFIRMED
DATA_CONFIRMED
REPRODUCED
FIXED
VERIFIED

Do not present assumptions as confirmed bugs.

Every confirmed implementation bug must include:

- affected file;
- affected function;
- actual code location;
- expected behavior;
- observed behavior;
- evidence;
- regression test where technically possible;
- impact on historical statistics.

Never invent unavailable market data, SQL metrics,
test results or measured performance.

====================================================
RULE 03 — STRICT SHADOW ISOLATION
====================================================

APC must not:

- send real trading orders;
- place or cancel real orders;
- change real leverage;
- change real margin mode;
- transfer funds;
- enable LIVE automatically;
- modify real account configuration.

No profitability metric may automatically activate
LIVE trading.

Research profiles must have no reachable real order
submission path.

All live_readiness flags are informational only.

====================================================
RULE 04 — PRESERVE EXISTING DATA
====================================================

Never delete or rewrite historical APC trades,
evaluations or results from previous versions.

Before each schema migration:

1. Create a transactionally consistent backup.
2. Validate backup integrity.
3. Validate restoration procedure.
4. Verify historical row counts.
5. Verify existing data remains unchanged.
6. Provide rollback instructions.

Never use destructive migration without explicit
human authorization.

Do not delete snapshots referenced by existing
evaluations, positions or research datasets.

====================================================
RULE 05 — NO BLIND PARAMETER RELAXATION
====================================================

Never change the following baseline parameters
solely because trade count is low:

RVOL
ImpulseATR
BodyRatio
PullbackRatio
Confirmation volume
Spread
Venue desync
Stop distance
Friction ratio
Score threshold
BTC filters
Funding filters
TP levels
Trade timeout
Risk percentage
Maximum leverage

All trading parameter modifications must be:

- motivated by measurable evidence;
- implemented in an isolated research profile;
- versioned;
- compared against the frozen baseline;
- validated on independent future data.

Do not reduce estimated commissions or slippage
to artificially improve simulated profitability.

====================================================
RULE 06 — CANDIDATE LIFECYCLE
====================================================

A market event is a reason to observe an instrument,
not an immediate order instruction.

Separate:

event registration eligibility;
candidate lifetime;
impulse association window;
confirmation freshness;
execution retry window.

An execution rejection before a valid structural
setup exists must not destroy a future candidate.

Failure of k=1 must not automatically eliminate
k=2 or k=3.

A single market event may produce multiple valid
impulse hypotheses.

Do not select an impulse using future profitability.

Candidate state must survive process restart.

Duplicate events may refresh context but must not
create duplicate positions or indefinitely extend
expired candidate lifetimes.

====================================================
RULE 07 — PROFILE INDEPENDENCE
====================================================

Shared components:

- immutable market snapshots;
- raw events;
- normalized candles;
- market quotes;
- order book snapshots;
- contract metadata;
- identical mathematical features.

Independent components:

- trading filters;
- eligibility;
- score;
- candidate decisions;
- position state;
- available capital;
- risk limits;
- cooldowns;
- execution attempts;
- exit state;
- performance statistics.

A BASELINE rejection must not prevent a valid
GEOMETRY_RESEARCH opportunity.

A rejected profile must never terminate another
profile's eligible observation.

Use the union of eligible research opportunities
when requesting execution snapshots.

====================================================
RULE 08 — TIME AND CAUSALITY
====================================================

All trading decisions must use only information
available at the actual decision timestamp.

Store separately:

market_event_ts
published_ts
received_ts
candle_close_ts
snapshot_ts
decision_ts
execution_ts

Never use:

future candles;
future OI;
future Telegram context;
future order book information;
future best execution price.

Late information must not retroactively improve
an earlier decision.

Restored candidates must never create backdated
virtual entries at historical prices.

====================================================
RULE 09 — MARKET DATA INTEGRITY
====================================================

Concurrent HTTP requests do not guarantee
synchronized exchange market data.

Store and validate:

exchange_event_ts;
request_sent_ts;
response_received_ts;
network_rtt;
quote_age;
quote_time_skew;
timestamp_source;
timestamp_reliability.

Do not treat local receipt time as a verified
exchange event timestamp.

Use Decimal for raw price comparisons.

Never round spread or basis before threshold checks.

Never substitute candle close, mark price or last
trade price for required BestBid/BestAsk quotations.

Prevent silent changes of reference exchange during
a pattern evaluation.

If reference continuity cannot be guaranteed,
rebuild the complete pattern from one consistent
reference source or explicitly invalidate it.

====================================================
RULE 10 — EXECUTION RETRY
====================================================

After a structural setup is confirmed, temporary
execution problems may be retried only within a
predefined execution policy and confirmation TTL.

Use the first chronologically valid execution
opportunity.

Never select the best historical quote observed
during a retry window.

Revalidate all relevant market, structural,
economic and risk conditions before each entry.

Record every execution attempt and its reason.

Do not allow repeated attempts after signal expiry
or structural invalidation.

====================================================
RULE 11 — EXECUTION VENUE SELECTION
====================================================

Select an execution venue only among currently
eligible and genuinely available venues.

Construct an independent TradePlan for each venue.

Account for:

instrument mapping;
price scale;
contract multiplier;
tick size;
quantity step;
minimum quantity;
minimum notional;
actual fees;
market depth;
expected slippage;
capital availability;
margin availability.

Use a deterministic ranking policy.

Once a position is opened, its execution venue
must remain locked.

Never simulate unavailable capital or impossible
cross-exchange execution.

====================================================
RULE 12 — REALISTIC FILL ACCOUNTING
====================================================

A touched limit price is not guaranteed execution.

Support multiple explicitly versioned fill models.

Track:

requested_qty;
filled_qty;
remaining_qty;
average_fill_price;
realized_fees;
realized_pnl;
unrealized_pnl.

Partial fills must not be counted as complete fills.

For the frozen baseline, activate TP1-dependent
protection only after planned TP1 quantity has
been completely executed.

All fill processing must be idempotent.

Missing market data must be marked as incomplete
or uncertain.

Never interpret missing observations as proof
that a protective stop was not triggered.

Do not double-count market impact and slippage.

====================================================
RULE 13 — ATOMIC PORTFOLIO RISK
====================================================

Before creating a virtual position, atomically
validate:

free position slots;
existing symbol exposure;
available capital;
available margin;
total open risk;
daily risk budget;
directional exposure;
correlated exposure.

Position registration and reservation of resources
must be protected from concurrent race conditions.

Use database-level uniqueness where applicable.

If critical position or market state is unknown,
block new entries.

Prioritize management of existing positions over
all candidate discovery and analytics.

====================================================
RULE 14 — OBSERVABILITY
====================================================

Every trading opportunity must be explainable.

Distinguish:

MARKET_EVENT
CANDIDATE
SETUP_HYPOTHESIS
EVALUATION
EXECUTION_ATTEMPT
STRUCTURAL_SIGNAL
EXECUTABLE_SIGNAL
OPENED_POSITION

Do not combine these entities into one misleading
trade funnel counter.

For every check support:

PASS
FAIL
NOT_EVALUATED
INSUFFICIENT_DATA

A missing calculation is not a failed calculation.

Provide raw metric, threshold, comparison result
and available rejection reasons.

Technical failures must be counted separately from
valid market-based rejections.

====================================================
RULE 15 — REPRODUCIBILITY
====================================================

Given identical:

market snapshots;
configuration;
portfolio state;
event sequence;
evaluation timestamps;

the trading engine must return identical decisions.

Results must not depend on thread completion order,
dictionary iteration order, process restart or
unrelated network requests.

Store:

strategy_version;
signal_model_version;
candidate_policy_version;
execution_policy_version;
fill_model_version;
risk_model_version;
profile_id;
config_hash;
build_commit.

Exclude all secrets from configuration fingerprints
and diagnostic records.

====================================================
RULE 16 — RESEARCH METHODOLOGY
====================================================

Separate research stages:

TECHNICAL_VALIDATION
DISCOVERY
CONFIGURATION_FREEZE
OUT_OF_SAMPLE_VALIDATION
EXECUTION_VALIDATION

Research data used for parameter selection must
not be treated as independent confirmation data.

No research profile becomes the new baseline only
because it has the highest historical expectancy.

Evaluate:

net expectancy;
profit factor;
drawdown;
return on allocated capital;
risk-adjusted returns;
confidence intervals;
market regime stability;
execution sensitivity;
concentration by day and symbol;
incremental trades;
performance under realistic portfolio limits.

Use paired comparisons for profiles observing the
same market opportunities.

Account for dependence between correlated trades.

Do not count five research profiles as five times
more independent observations.

====================================================
RULE 17 — AUTOMATED TESTING
====================================================

Preserve existing valid regression tests.

Never remove, skip or weaken a test merely to make
the test suite pass.

When an intended behavior change invalidates an
existing test, document the changed specification
and replace the test with stronger relevant coverage.

Run:

python -m pytest -q -W error

Report actual test counts:

passed;
failed;
skipped;
warnings;
newly added tests.

Do not claim execution of tests that were not run.

Each critical bug fix must have reproducible
regression coverage whenever technically feasible.

====================================================
RULE 18 — PERFORMANCE AND CONCURRENCY
====================================================

Use bounded concurrency.

Do not create unlimited executor pools, threads,
queues or repeated API requests.

Never hold global application locks or SQLite
write transactions while waiting for network I/O.

Respect exchange API rate limits.

Prioritize:

1. Open-position protection and accounting.
2. Critical health checks.
3. Time-sensitive execution windows.
4. Candidate evaluation.
5. Market scanning.
6. Diagnostics and research.

Heavy diagnostics must not delay position management.

Monitor:

loop latency;
queue size;
database latency;
HTTP errors;
API rate limits;
memory usage;
disk growth;
missed confirmation windows.

====================================================
RULE 19 — DEPLOYMENT CONTROL
====================================================

Development and testing may proceed autonomously
within the approved release scope.

Do not autonomously:

enable LIVE;
increase trading risk;
increase leverage;
modify production secrets;
perform destructive database operations;
replace the baseline trading model;
deploy an unapproved release;
change research conclusions into production rules.

A release must have:

scope;
code changes;
migration plan;
test report;
known limitations;
rollback plan;
acceptance criteria.

Stop at the mandatory v1.2.4 market observation
checkpoint before deploying Wave 2.

====================================================
RULE 20 — REQUIRED ENGINEERING REPORT
====================================================

After every implementation stage provide:

1. Current version and commit.
2. Confirmed root causes.
3. Remaining hypotheses.
4. Files changed.
5. Database changes.
6. Configuration changes.
7. Trading behavior changes.
8. New automated tests.
9. Actual test results.
10. Backward compatibility status.
11. Historical data preservation status.
12. Known risks and limitations.
13. Rollback procedure.
14. Acceptance gate status.
15. Recommended next action.
16. Whether explicit human approval is required.

Never conceal unresolved uncertainty behind a
successful deployment or a profitable trade sample.

END OF MANDATORY ENGINEERING RULES.
