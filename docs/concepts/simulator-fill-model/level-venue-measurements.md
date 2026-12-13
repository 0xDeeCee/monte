# Level Venue Measurements

How each enabled level venue orders its trades against its book messages, and
the recordings that show it. Read this when checking a venue's setting or
enabling a new one; the model itself is in [Level Venues](level-venues.md).

## Contents

- [Summary](#summary)
- [How trades were matched](#how-trades-were-matched)
- [Per venue](#per-venue)
- [Enabling another venue](#enabling-another-venue)

## Summary

Each venue's book messages and book lead are set in
`QueueModel::for_instrument` (`crates/simulator/src/simulator/level_queue.rs`).

| Venue | Book messages | Order | Book lead |
| --- | --- | --- | --- |
| HelloTrade | Image of visible levels, every message | Trades first | none |
| Binance (spot, perpetual) | Changes every 100 ms (image of 20 levels before 2026-10-28) | Trades first | none |
| Bitget (spot, perpetual) | Changes every 20 ms | Trades first | none |
| Bybit (spot, perpetual) | Changes every 20 ms | Trades first | none |
| OKX (spot, swap) | Changes every 100 ms | Trades first | none |
| Lighter | Changes | Trades first | none |
| Extended (spot, perpetual) | Changes (100 ms full + 10 ms BBO) | Mixed (7/9 trades first, 2/9 book first up to 3.2 ms) | 5 ms |
| Kraken (spot) | Changes | Trades first | none |
| Coinbase | Changes | Book usually first | 100 ms |
| Gate (spot, perpetual) | Changes every 20 ms | Mixed; book leads in bursts | 200 ms |
| Polymarket (prediction market) | Changes (`price_change`) + post-match `book` | Book first (90–95% of trades, p50 21.6 ms, p90 39.5 ms) | 50 ms |
| Hyperliquid | Image of 20 levels a side | Book first | 5 ms |

## How trades were matched

- **Matching:** each trade is compared with the book message whose drop at
  the trade's price equals the trades there since the level last changed (the
  trade leads), or the trades there before it next changes (the book leads).
- **Data:** unless noted, the BTC figures are from 5.5 minutes recorded on
  2026-10-26 from 02:30:07 UTC, the recording the simulation fixtures are cut
  from.

## Per venue

### HelloTrade

- **Trades first.** Over 2026-10-20 to 10-22, 8,233 BTC trades came 50 ms
  (median) before the image that showed them, and 89 after.
- **Tiny prints.** Its 1e-8 BTC prints, twice a minute, are what the
  trade-through cap is for.
- **One order per level.** A level is almost always one order at a price with
  eight decimals, so an order of ours on a coarser tick is usually at the
  front of its own level.
- **No modify priority.** Live HelloTrade order entry sends a modify as a
  cancel and a new order, so it keeps no priority there either.

### Binance (spot and perpetual)

- **Perpetual diff-depth: trades first.** A diff carries the exchange's
  transaction time, as trades do. In 7.8 hours of ETHUSDT perp on 2026-11-19
  from 13:30 UTC, no diff stamped after a trade arrived before it, out of
  2,934,650 trades; 6,410 (0.22%) arrived after a diff stamped in the same
  millisecond. Spot diff-depth recordings have not been measured: spot diffs
  carry only an event time, and spot keeps the setting its images measured.
- **Images before diff-depth.** The figures below are from the 20-level
  partial stream the recorder used before 2026-10-28.
- **Perpetual: trades first.** A perpetual's image carries the exchange's
  transaction time in milliseconds, as its trades do. In 30 minutes of BTCUSDT
  perp on 2026-10-22, no image stamped after a trade arrived before it, out
  of 218,780 trades; 470 (0.21%) arrived after an image stamped in the same
  millisecond.
- **Spot: trades first.** Spot images carry no exchange time. In 30 minutes of
  spot BTCUSDT on 2026-10-25, 21,213 trades that cleared a level came before
  the image without it.
- **Levels no image showed.** Trades often print at a level posted and traded
  between two images. The model fills an order of ours resting there first,
  as it was there first.
- **Depth.** Twenty levels cover about $4 of a BTCUSDT book either side. An
  order of ours 0.25 bp from the midpoint is in view in 99% of images; at
  0.5 bp, about a third.
- **Zero prints.** It prints the odd trade with zero price and size, 9 of the
  12,644 in the perpetual fixture's minute. The simulator ignores them rather
  than read one as a print through everything better, which is a whole side
  of the book.

### Bitget (spot and perpetual)

- **Trades first.** Measured on live `BTCUSDT` spot and USDT-settled linear
  perpetual streams on 2026-12-07: `publicTrade` publishes with ~1 ms median
  venue lag (`outer_ts - T` p50 1 ms, p99 2–5 ms), while `books50` pushes
  incremental updates on a 20 ms cadence. Across 238 spot trades and 1,771
  perpetual trades over 25 s each, 100.0% arrived with `T >= last_book_ts`
  (0.0% after a book update stamped past the trade).
- **Depth.** 50 levels a side (`books50`), with zero-size updates for levels
  leaving depth; zero locked or crossed books across 3,155 spot packets and
  3,875 perpetual packets in the 65 s validation recordings.
- **Book lead:** none (`0`).

### Bybit (spot and perpetual)

- **Trades first.** 502 of 523 matched spot BTCUSDT trades and 3,211 of 3,491
  perpetual ones came first; their changes followed within 31 ms.
- **Depth.** Those are 50-level recordings. Since 2026-10-29 the recorder
  merges depths, and the top of the book also changes every 10 ms.

### OKX (spot and swap)

- **Trades first.** All 399 matched spot BTC-USDT trades came first, and
  3,264 of 3,545 swap ones. Their changes followed within about 100 ms.
- **The other 281 swap matches** came 250 ms apart at the median: too slow to
  be the book leading rather than a cancel and a later trade at the same
  price.
- **Older recordings.** Before the `books` channel, recordings held five-level
  images; the simulator reads those as images.

### Lighter

- **Trades first.** 2,589 of 2,592 matched BTC trades came first, their
  changes within 143 ms.

### Extended

- **Merged 100 ms full book + 10 ms BBO.** Measured live on `BTC-USD` on
  2026-12-11: full book (`orderbooks/BTC-USD`, 100 ms) had lag p50 = 86 ms,
  p95 = 130 ms (1,461 bids / 4,512 asks); BBO (`orderbooks/BTC-USD?depth=1`,
  10 ms) had lag p50 = 76 ms, p95 = 76 ms.
- **Trade-vs-book ordering (7-minute live `BTC-USD` recording, 9 seeded trades):**
  7 of 9 matched trades arrived **before** the 10 ms BBO update that showed them
  (+5.6 ms to +13.2 ms, median +8.9 ms), while 2 of 9 arrived **after** the
  10 ms BBO update that already reflected them (-0.7 ms and -3.2 ms). Because
  over 20% of trades arrive after the BBO tick, `trades_lead_the_book` is
  `false` on the live Engine.
- **Book lead:** `5 ms` (`5_000_000` ns), `crossing_spares_canceling: false`.

### Kraken (spot)

- **Trades first, on every pair recorded.** Of 439 matched trades across
  USDC/USD, BTC/USD, and ETH/USD, none came after the change that showed it,
  and none hit an already-empty level.
- **Timing.** Changes followed within 3.4 ms on USDC/USD, 22.2 ms on BTC/USD,
  and 6.0 ms on ETH/USD; 0.2 ms or less at the median.
- **Data.** Kraken has no MON market, so these are from USDC/USD on 2026-11-11
  from 05:29 UTC, and BTC/USD and ETH/USD the same day from 13:06
  ([Kraken](../../analysis/leading-trades.md#kraken)).
- **Depth.** BTC/USD and ETH/USD rest at the subscribed 1,000 levels a side,
  so on about a third of its book messages the recorder drops the level that
  fell out of depth and archives a removal for it. A replayed book matches the
  one it verified.

### Coinbase

- **Book usually first.** 436 of 598 matched BTC-USD trades came after the
  change that showed them: by 14 ms at the median, and under 90 ms for 99 in
  100. In the older fixtures, 29% and 40% did in 70 seconds of BTC-USD and
  ETH-USD.
- **The other 162 trades** came first, their changes up to 600 ms after.
- **Book lead:** 100 ms.

### Gate (spot and perpetual)

- **Mixed ordering; book leads in bursts.** Over 65 seconds on 2026-12-06 from
  23:07:59 UTC across `BTC_USDT` and `ETH_USDT` spot and USDT perpetuals, OBU
  (`ob.<PAIR>.50`, 20 ms cadence) stayed at ~47 ms median receive-minus-exchange
  delay while the trade stream lagged in bursts (up to 90 ms on spot and
  380-645 ms on perpetuals):
  - `GATE.BTCUSDT`: 299 trade-first vs 114 book-first (p95 book lead 162 ms;
    98 of 114 had `t_us > create_time_us`).
  - `GATE.ETHUSDT`: 79 trade-first vs 45 book-first (p95 book lead 136 ms;
    33 of 45 had `t_us > create_time_us`).
  - `GATE.BTCUSDTP`: 1,191 trade-first vs 1,167 book-first (p95 book lead
    148 ms; 1,086 of 1,167 had `t_us > create_time_us`).
  - `GATE.ETHUSDTP`: 406 trade-first vs 216 book-first (p95 book lead 120 ms;
    210 of 216 had `t_us > create_time_us`).
- **Depth.** 50 levels a side, with zero-size updates for levels leaving depth;
  zero locked or crossed books across all 13,974 packets.
- **Book lead:** 200 ms (covers p95 while avoiding misclassifying genuine
  cancels as shown trades during the 380-645 ms perp trade-lag tail on a 20 ms
  book).

### Hyperliquid

- **Book first.** Each block's image comes about a tenth of a millisecond
  before that block's trades, for all 205 matched BTC trades.
- **Depth.** 20 levels a side, in whole dollars on BTC.
- **Book lead:** 5 ms.

### Polymarket

- **Book first.** Measured on two live 5-minute BTC Up/Down recordings on
  2026-12-11 (123 trades on `btc-updown-5m-1796976900` Up and 376 trades on the
  checked-in `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` recording): 90.2%
  and 94.7% of trades had an exact passive level reduction on the book *before*
  `last_trade_price` arrived (median `trade_rx - book_rx = 21.6 ms`, p90 =
  `39.5 ms`; see [Handling Leading Trades](../../analysis/leading-trades.md#polymarket)).
- **Depth.** Uncapped full book (`price_change` deltas + post-match `book` snapshots).
- **Book lead:** 50 ms.

### QFEX

Measured 2026-12-12 on live `wss://mds.qfex.com` across `US100-USD`, `US500-USD`,
`CL-USD`, `GOLD-USD`, `SILVER-USD`, `NVDA-USD`, `TSLA-USD`, and `AAPL-USD`:

- **Trades first.** `level2` pulses a full 20-level snapshot every 500 ms
  (median `recv - venue` 119 ms), while `trade` prints in real time (median
  `recv - venue` 74 ms). All 11 observed trades arrived 167–497 ms before the
  next 500 ms `level2` image that reflected them.
- **Depth.** 20 levels a side (`images = true`).
- **Book lead:** 0 ms.

## Enabling another venue

- **Check how its trades are ordered against its book messages** first, as
  above.
- **Databento** (`mbp-1`/`cmbp-1` send only the best level, and `mbp-10` /
  `mbo` have no queue model wired in yet).
