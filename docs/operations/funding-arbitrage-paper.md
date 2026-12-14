# Funding Rate Arbitrage Paper Bot

The paper bot polls public perpetual market data from Hyperliquid, RISEx,
and Lighter. It uses simulated fills and estimated funding cashflows.
Run it from the repository root with Python 3.10 or later.

Scan once for ranked assets and funding spreads.

```sh
PYTHONPATH=src python3 -m monte.funding_arbitrage --once
```

Run a continuous paper session with at most $100 of notional per leg.

```sh
PYTHONPATH=src python3 -m monte.funding_arbitrage --paper funding-paper.sqlite --notional 100
```

The terminal shows the top 25 assets by combined USD open interest, each
venue's funding rate in bps per hour, and the open paper hedge, if any.
A dash means the venue has no rate for that asset in the current scan.
The table refreshes in place when run interactively. Add `--json` for one
JSON object per poll, for example when piping into `jq`.

Use the same SQLite file to resume after stopping or restarting. The database
stores the open position and the order, funding, and close events. Add
`--once` in paper mode to process one poll.

## Selection and execution

- Rank assets listed on at least two selected venues by the sum of open interest
  in dollars, calculated as base open interest times mark price. Evaluate the
  first 25 assets. The scanner matches native base symbols and starts with
  Hyperliquid's default perpetuals, unlocked RISEx perpetuals, and
  Lighter's active native perpetuals. Instruments with different native symbols
  or non-unit Lighter contract multipliers are outside this universe. The
  comparison treats USD and USDC quotes as equivalent.
- Compare rates in basis points per hour. Use Hyperliquid's hourly rate, one
  eighth of Lighter's REST comparison rate, and RISEx's published interval.
  Buy on the lower funding venue and
  sell the same base quantity on the higher funding venue. The default entry
  threshold is 0.1 bps per hour. The estimated carry at the current rates over
  seven days must cover the current round-trip bid-ask cost and estimated fees.
  These defaults are set by `--min-hourly-bps` and `--expected-hold-hours`.
- Require an absolute cross-venue midpoint gap of at most 20 bps and an
  adverse executable entry gap of at most 20 bps. Both gaps use the mean of
  the compared prices as the denominator. Size to the smaller visible
  top-of-book quantity, subject to both venue grids, their order minimums,
  and the per-leg notional cap.
- Model both orders as immediate-or-cancel limits at the current offer and bid.
  They are assumed to fill together at the displayed prices. The model allows
  one open hedge and does not simulate queue position or independent fills.
  Fee estimates use 4.5 bps on Hyperliquid, 3 bps on RISEx, and at least the
  2.8 bps Premium-tier taker rate on Lighter.
- Hold for at least 24 hours and require a complete rolling 24-hour window of
  modeled funding settlements for both legs. The default funding-based exit
  requires both the rolling net funding and the current projected net funding
  to be zero or negative. A profitable funding window keeps the hedge open
  even when a single quote turns negative. Use `--funding-window-hours` to
  change the window and `--exit-hourly-bps` to change the exit threshold.
  Exits use paired reduce-only limits and require enough quoted depth to close
  both legs.

Funding is estimated using the last recent quote before each modeled settlement.
A missing settlement quote is excluded from cashflow and from the holding
requirement. On restart, positions saved by an earlier version keep their
funding totals and seed the rolling window from their saved funding events.
Settlements use the UTC hour on Hyperliquid and Lighter and the
published schedule on RISEx. The RISEx current contract rate is used as a
proxy for the upcoming rate. The paper model uses the Hyperliquid oracle,
Lighter index, and RISEx mark to estimate payment notional.

If any selected venue's market feed fails, the bot reports the error and
suspends new entries. It continues tracking existing legs as data allows. You
can explicitly select a two-venue universe with repeated `--venue` options.
In scan mode, `funding_candidates` ranks spreads before checking live order
books. Paper mode also checks the books and reports simulated executions.

## Leveraged paper exits

Use a separate SQLite file for a leveraged trial. This example caps each
leg at $1,000 notional, or $100 modeled initial margin at 10× leverage.

```sh
PYTHONPATH=src python3 -m monte.funding_arbitrage \
  --paper funding-paper-leverage-test.sqlite --notional 1000 --leverage 10 \
  --stop-loss-pct 2 --take-profit-pct 2
```

The thresholds are percentages of the sum of both legs' initial margin.
The bot estimates combined close P&L from the long's bid, the short's ask,
recorded funding, and estimated entry and exit fees. These exits can trigger
during the funding warm-up. A triggered stop stays pending across restarts
until both legs have enough quoted depth. Take-profit requires both legs to
be fillable while the target is met. The simulator records both reduce-only
limit fills together in the same transaction.

The leverage and thresholds are saved when a new hedge opens. Leverage is
modeled through initial margin and return on margin. This test omits venue
liquidation and simulates paired fills from the quoted book.

## Reviewing skipped entries

The paper database records a `paper_entry_rejected` event for each candidate
the bot evaluates and skips. Each record includes the failed check, both
markets, the quoted funding spread, the per-leg cap, both books when available,
and the values used in the check. A feed failure that prevents entry scanning
is recorded as `paper_entry_scan_blocked`. This records new scans as they happen.

```sh
sqlite3 -readonly funding-paper.sqlite "SELECT datetime(timestamp,'unixepoch','localtime'), data FROM events WHERE json_extract(data,'$.type') IN ('paper_entry_rejected','paper_entry_scan_blocked') ORDER BY id DESC LIMIT 10;"
```

## Reviewing higher-funding alternatives

While a paper hedge is open, each complete poll records the strongest quoted
alternative if its funding spread exceeds the held hedge's spread. The live
table's Funding watch line shows whether the latest poll saved one. The record
includes both hedge directions, the extra funding in bps per hour, and the
held hedge's estimated closing P&L after fees and recorded funding. A dash
means a fresh, adequately sized closing quote or complete funding history
was unavailable. Alternatives are based on funding quotes, with executable
entry prices and costs left for later review.

Show the latest 25 saved observations without making market-data requests.

```sh
PYTHONPATH=src python3 -m monte.funding_arbitrage --paper funding-paper.sqlite --review
```

Add `--json` to export all saved observations as newline-delimited JSON.

[Hyperliquid funding](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding),
[RISEx market data](https://developer.rise.trade/reference/marketservice_getmarkets),
and [Lighter funding](https://docs.lighter.xyz/trading/funding).
