# Kraken Market Data

Live-only CRC32-checksummed level-book and trade feed for Kraken spot pairs over WebSocket v2.

| | |
| --- | --- |
| **Products & IDs** | Spot pairs (`KRAKEN.BTCUSD`, `KRAKEN.USDCUSD`) |
| **Book** | CRC32-verified incremental diffs (`book`, depth 1,000) plus synthetic removals for displaced levels and 1-minute verified book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade to the book on arrival |
| **Per-event updates** | **Near per-event (not guaranteed 1:1)** for book (`book` sends unthrottled incremental L2 diffs with no sequence numbers); **Aggregated** for trades (average-priced per trade, batched across taker orders in WebSocket frames). |
| **Same-event correlation** | **No** — book rows have `sourceSequence = null` (Kraken numbers no book messages), trades carry `trade_id`, and no order or match ID links trades to each other or to a book update. |
| **Venue time ⇒ distinct event** | **No** — `book` and `trade` carry separate channel-level microsecond `timestamp`s (book updates follow trades by ~0.2 ms median, up to 22 ms), and synthetic minute images use `receivedTimestampNs`. |
| **Clock** | Replay on `receivedTimestampNs`; venue event time preserved in `timestampNs` (`supports_venue_time`: **no**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for an image, ≤ 60 s; replay ≤ 15 min lookback); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · [Kraken Order Entry](../order-entry/kraken.md) |
| **Units** | Base units only (`lot == "unit"`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **No sequence numbers — CRC32 checksum is the only gap check:** Kraken numbers no book message; the recorder verifies every update's top-10 CRC32 checksum using exact `AssetPairs` precisions and drops any failing message before resubscribing.
- **Use v2 pair spelling (`BTC/USD`, not `XBT/USD`):** WebSocket v2 rejects `XBT/USD` with `Currency pair not supported` (even though REST `AssetPairs` still reports `XBT` in `altname`/`wsname`).
- **Average trade prices & multi-taker batching:** Kraken documents each trade's price as the trade's average, and one `trade` message may batch trades from different taker orders (up to 17 on BTC).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"pair": "BTC/USD"}` (the WebSocket v2 pair, such as `BTC/USD` or `USDC/USD`). The subscribe must carry the v2 spelling: v2 spells Bitcoin `BTC` and rejects `XBT/USD` with `Currency pair not supported`. REST `AssetPairs` still reports the old spelling in `altname` and `wsname`, but accepts the v2 pair as its `pair` query and keys its answer by it.
- **Instrument ID:** the v2 pair's base then quote (`BTC/USD` → `KRAKEN.BTCUSD`, `USDC/USD` → `KRAKEN.USDCUSD`), defined in `crates/venues/src/kraken.rs`.
- **Validation & precisions:** at startup and whenever the recorded-instruments file changes, the recorder looks each pair up on `AssetPairs` (`KRAKEN_REST_URL`) and refuses unlisted pairs or pairs whose volume is not in base units (`lot` other than `unit`). `pair_decimals` and `lot_decimals` always come from the venue, never the host — the recorder computes the book checksum at those precisions, so a wrong value fails every book message rather than mis-scaling one.
- **Units:** base units only, so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, pair, kind, base, quote, and the two precisions under `market_definition`, so a pair any installation recorded replays and registers; see [Market Definitions](../../architecture/market-definitions.md).
- **No MON market:** Kraken lists none, so measurements below use `USDC/USD`, `BTC/USD`, and `ETH/USD`.

### Book

- **Venue channels:** `book` (depth 1,000 by default via `KRAKEN_BOOK_DEPTH`: `10`, `25`, `100`, `500`, or `1000`) and `trade` on the public spot WebSocket v2 endpoint (`wss://ws.kraken.com/v2`).
- **Checksummed incremental updates:** `book` sends one venue snapshot on subscribe, then level changes (one or two levels per message, each the new aggregate quantity at a price, `0` removing it). Because Kraken numbers no book message, the recorder checks every message's CRC32 checksum of the top 10 levels per side and archives and publishes only verified messages.
- **Levels pushed out of depth:** Kraken does not send a removal for a level pushed outside the subscribed depth, so the recorder synthesizes one. `USDC/USD` rests a few hundred levels so this adds nothing there; `BTC/USD` and `ETH/USD` rest the full 1,000 levels per side, and about a third of messages displace a level. A replayed book matches the one the recorder verified.
- **Book images:** Kraken's subscribe snapshot (once verified) and a minute image of the recorder's verified book every minute.
- **Rate:** ~123 book messages/s on BTC, 112 on ETH, and 4 on USDC (2026-11-11).
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default), which is much shallower than Kraken sends (and most of the `USDC/USD` tail is far outside any cap); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from minute images on 2026-11-11; BTC and ETH at 13:06 UTC, `USDC/USD` from 05:29 UTC; BTC and ETH rest at the subscribed 1,000-level cap):

  | BTC | ETH | USDC/USD |
  | --- | --- | --- |
  | 1,000 levels/side (~330 bps bid, ~900 bps ask) | 1,000 (~1,500 bps bid, ~2,050 bps ask) | ~115 bids / ~110 asks around 0.9997 midpoint; bids reach near zero and asks past $2,500,000 |

### Trades and book alignment

- **Public trades (`trade`):** subscribed without its snapshot of recent trades (which a reconnect would otherwise archive twice). Each trade is archived as one row with the taker's side, Kraken's trade ID as `tradeId` and `sourceSequence`, and its `ordType`.
- **Average price & batching:** Kraken documents the price as the trade's average, and one message may batch trades from different taker orders. On BTC a third of messages carry more than one trade (up to 17); on ETH and USDC usually one.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`); see [Trades](../../architecture/venue-book-messages.md#trades).
- **Trades lead the book on every pair recorded:** of 439 matched trades across `USDC/USD` (2026-11-11 from 05:29 UTC), `BTC/USD`, and `ETH/USD` (same day from 13:06 UTC), none came after the book change that showed it, and none hit an already-empty level. Book changes followed within 3.4 ms on `USDC/USD`, 22.2 ms on `BTC/USD`, and 6.0 ms on `ETH/USD` (0.2 ms or less at the median).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its book on arrival; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md#kraken).
- **Simulation:** uses `QueueModel::Levels` of changes with zero book lead (`QueueModel::for_instrument`); see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#kraken-spot).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder's clock when the message arrived). Minute images are stamped when written. Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** the venue's event time is preserved as `timestampNs`. `supports_venue_time` is `false` (recordings' venue-to-recorder delay runs negative and drifts by tens of milliseconds within an hour, so Kraken's venue clock disagrees with our clock).

## Gaps and Validity

- **Failed checksum:** a message that fails CRC32 verification is neither archived nor published. The recorder resubscribes the pair and ignores updates until the new snapshot resets the book. Three mismatches with no verified update between them exit the recorder with an error.
- **Seeding:**
  - **Replay** seeds from the newest archived snapshot within 15 minutes before start, then replays events after it, giving a complete book from the first packet from the first recording on (the subscribe snapshot covers the minute before the first minute image).
  - **Live** waits for a book image rather than seeding from level updates, so it is complete within 60 s. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Disconnects & exit conditions:** the recorder exits with an error for systemd to restart it on a `Close` frame, a request Kraken rejects, 15 s with no message (Kraken sends a heartbeat every second), or three book checksum mismatches with no verified update between them. The restart splits the window where data is missing. Kraken is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)).
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `kraken_recorder` (`crates/market_data/src/kraken/`), run as `monte-recorder-kraken` against `wss://ws.kraken.com/v2`. Subscribes to `book` at `KRAKEN_BOOK_DEPTH` (with snapshot) and `trade` (without snapshot).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "kraken",
    "binary": "kraken_recorder",
    "instruments": [
      { "pair": "BTC/USD" },
      { "pair": "USDC/USD" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Kraken books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "KRAKEN.BTCUSD": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `KRAKEN_WS_URL` | `wss://ws.kraken.com/v2` | Public spot WebSocket v2 endpoint |
  | `KRAKEN_REST_URL` | `https://api.kraken.com` | `AssetPairs` lookup |
  | `KRAKEN_BOOK_DEPTH` | `1000` | Subscribed depth: `10`, `25`, `100`, `500`, or `1000` |

### Output

```text
MARKET_DATA_ROOT/kraken/events/<pair>/YYYY/MM/DD/START_STOP.avro
```

- `<pair>` is the WebSocket symbol with `-` for `/`, so `USDC/USD` writes under `USDC-USD` and `BTC/USD` under `BTC-USD`.
- **Schema:** one event stream of Avro OCF segments, schema [kraken_market_event.avsc](../../../crates/market_data/schemas/kraken_market_event.avsc).
- **Segment naming and rotation** are shared with the other public WebSocket recorders; see [Shared Layout](../../reference/market-data-spec/public-feeds.md#shared-layout).

::: details Checksum verification & archived row types
#### Checksum

- **What it covers:** a CRC32 of the 10 best asks from the lowest, then the 10 best bids from the highest, each formatted as price then quantity as sent, without the decimal point and leading zeros.
- **How it is checked:** the recorder keeps the local book and verifies the checksum after each message, reading prices and quantities directly from the JSON text rather than a float so the digits match Kraken's.
- **Precisions:** `pair_decimals` and `lot_decimals` read from `AssetPairs` at startup and written into each segment's `market_definition`. Any value with more decimals is rejected.

#### Archived rows

- **`Snapshot`:** Kraken's snapshot on subscribe (once verified), plus every minute a `Snapshot` imaging the verified book (stamped when written) that replay seeds from.
- **`L2Update`:** a verified update containing its levels as sent, followed by a synthetic zero-size removal for each level pushed outside the subscribed depth.
- **`Trade`:** one row per trade, keyed by Kraken's trade ID.
- **Failed checksum:** writes no row.
:::

### Venue documentation

- [Kraken WebSocket v2 book channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book)
- [Kraken WebSocket v2 trade channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/trade)
