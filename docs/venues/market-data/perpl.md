# Perpl Market Data

On-chain order-by-order perpetuals feed for Perpl on Monad mainnet (chain 143), rebuilt from exchange contract event logs with synthetic order-expiry tracking.

| | |
| --- | --- |
| **Products & IDs** | Monad perpetuals (`PERPL.MONAUSDP`, `PERPL.BTCP`, `PERPL.SOLAUSDP`) |
| **Chain & finality** | Monad mainnet (chain 143) · `default` records **finalized** blocks (~2 s lag); `proposed` publishes ~0.55 s sooner |
| **Book** | Full **order-by-order** book with FIFO queue sequence; two streams (`order_events` + 1-minute `orderbook_snapshots`) plus `expired_orders.json` |
| **Trades vs. book** | **Atomic** — each maker fill arrives as a combined `TradeOrderUpdate::Perpl` with its depth reduction |
| **Per-event updates** | Yes for on-chain logs — each order/fill log archives 1:1 and book-moving logs emit normalized updates; order expiry emits no on-chain log and is synthesized as `OrderExpired` at `expiryBlock`. |
| **Same-event correlation** | Yes — `(blockNumber, transactionIndex)` / `transactionHash` and `logIndex` group logs of one transaction in both Avro and normalized `BlockchainAttrs` (`OrderRequest` / `OrderBatchCompleted` also delimit batches in Avro). |
| **Venue time ⇒ distinct event** | Yes on archived block `timestampNs` (different whole-second block times ⇒ different blocks and transactions; `venue_timestamp_ns` is `None` downstream). |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); UTC; `supports_venue_time`: **no** |
| **Seeding & backfill** | Walks the contract's book by default (`PERPL_SEED_FROM_CHAIN`), falling back to snapshots; **backfillable** in parallel and repairable |
| **Simulation & trading** | Order-by-order FIFO queue model · [Perpl Order Entry](../order-entry/perpl.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-perpl` after editing `instruments` (paused markets at startup are skipped until next restart/edit) |

::: warning Watch out
- **Orders expire silently on-chain:** the chain emits no log when an order's `expiryBlock` passes. The recorder emits a synthetic `OrderExpired` row (`transactionIndex = logIndex = i64::MAX`) and persists expired-order metadata in `checkpoint/expired_orders.json` — the one piece of state the archive cannot rebuild on its own (a later change can reference an expired order without its side or type).
- **Deploy consumers before new `source_event_type` tokens:** `OrderExpired` is a live `source_event_type` token, and live consumers reject unknown tokens; rebuild and deploy consumers before deploying a recorder that emits a new one.
- **Event stream mixes lifecycle events with book changes:** requests, failures, and position closes sit beside book-moving events, and `ClearingRemainingOrderLockBeyondBalance` is context rather than a depth removal.
:::

Shared on-chain recording behavior (modes, windows, snapshots, resume, finalized blocks, proposed channel): [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md). Order entry: [Perpl Order Entry](../order-entry/perpl.md).

## How the Feed Works

### Instruments

- **Native ID:** the numeric Perpl market ID, the exchange's `perpId` (`{"market_id": 10, "comment": "PERPL.BTCP"}`).
- **Instrument ID:** `<BASE><COLLATERAL>P`, resolved on-chain at startup via `getPerpetualInfo` and `getExchangeInfo` (for collateral), stripping a relisting's version (`SOL_v2` → `PERPL.SOLAUSDP`). Defined in `crates/venues/src/perpl/definition.rs`.
- **Paused perpetuals:** skipped with a warning so a retired listing never takes its live counterpart's name and one paused market never blocks others. A market paused at startup is recorded from the next restart or edit of the recorded instruments file.
- **Units:** quantities are in base units, so Perpl needs no `instrument-metadata.json` entry.
- **Market definitions:** every segment header carries `market_definition`. Older segments resolve via their market directory's `legacy-market.json` sidecar; see [Market Definitions](../../architecture/market-definitions.md#older-segments-sidecars).
- **Order entry mapping:** order entry finds a market's `perpId` in `crates/market_data/config/perpl-market-ids.json`, not from the chain; see [Perpl Order Entry](../order-entry/perpl.md#configuration).

### Book

The recorder fetches logs for the exchange instance address and decodes them in chain order (`block_number`, `transaction_index`, `log_index`):

- `OrderRequest` and `OrderRequestV2`
- `OrderPlaced`, `OrderChanged`, `OrderCancelled`, `OrderCancelledByAuthority`
- `MakerOrderFilled` and `MakerOrderFilledV2`
- `TakerOrderFilled` and `TakerOrderFilledV2`
- `ClearingOrder`
- `OrderPostFailed`, `UnableToCancelOrder`, `MakerOrderSettlementFailed`
- `OrderBatchCompleted`, `PositionClosed`

Book-building rules:

- **Within a transaction:** `OrderRequest` context fills in later order events that lack full market or order context.
- **What moves the book:** for book state alone, apply `OrderPlaced`, `OrderChanged`, `OrderCancelled`, `OrderCancelledByAuthority`, `MakerOrderFilled`, relevant `ClearingOrder` rows, `MakerOrderSettlementFailed`, and synthetic `OrderExpired` rows. Treat the rest as diagnostics or trade/position context. `ClearingRemainingOrderLockBeyondBalance` is context, not a depth removal.
- **Queue priority:** same-price quantity reductions keep FIFO priority; size increases and price changes lose it. Snapshots, replay, the live stream, and simulation all preserve this queue sequence.
- **Expiry:**
  - `OrderPlaced` carries a nullable `expiryBlock` (legacy placements recover it from the preceding `OrderRequest` in the same transaction).
  - An order remains executable during its expiry block; snapshots before that block keep it.
  - Synthetic `OrderExpired` rows follow all real events in the expiry block — including blocks with no market logs — with transaction and log indices of `i64::MAX`.
  - Expired orders leave displayed depth, while their metadata stays in `expired_orders.json` so a later change can recover the order's side.
  - Auxiliary events still advance the replay block clock. Old files without expiry rows remove expired depth at the next known block; exact empty-block timing requires a rebuild.
  - Every path reports an expiry as `OrderExpired` (live recording, replay of a recorded row, and replay pruning of an old file without one), regardless of file vintage or mode, with `order_qty_after` of zero.
- **Live stream subjects:** publishes on `md.perpl.<symbol>.default` and `.proposed`.

### Trades and book alignment

- **Maker fills are atomic with book updates:** Perpl replays as `SourceExchange::Perpl`, and each maker fill becomes a combined `TradeOrderUpdate::Perpl`, so the trade and the resting depth it removed arrive together.

### Clock and latency

- **Following vs. backfill timestamps:** a following recorder stamps each block on receipt and archives that as `receivedTimestampNs`; backfilled rows have no receive time and replay on whole-second block time (`timestampNs`). Snapshots are stamped on the minute of block time. All timestamps are UTC. See [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Finality lag:** on the `default` channel, finalized blocks arrive ~2 s after their whole-second block time. The `proposed` channel publishes ~0.55 s sooner from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-fetches from its newest archived book snapshot and resumes into the same segment; see [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Parallel backfills and repair:** any past range can be backfilled, and bounded backfills can run in parallel because each seeds from a walk of the contract's book; see [Perpl backfill](../../operations/data-backfill/perpl.md) and [Repairing recorded history](../../operations/data-backfill/perpl.md#repairing-recorded-history).
- **Quiet-market staleness:** the recorder publishes only blocks that touch the market plus 1-minute book snapshots, so a live feed goes stale only after **90 s** without an envelope; see [Feed Validity](../../architecture/feed-validity.md).
- **No reorg rewind on `default`:** only finalized blocks are recorded; `proposed` publishes from proposed blocks.

### Seeding

There is no checkpoint of the book itself.

- **Chain walk by default:** the recorder walks the contract's order book (`PERPL_SEED_FROM_CHAIN`, enabled unless `false`):
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at the block of the archive's newest snapshot.
  - Fresh live start with an empty archive: at the block before `START_BLOCK` (or before the finalized head when `START_BLOCK` is omitted).
- **Snapshot fallback:** if the walk is disabled or fails, the recorder seeds from the archive's newest snapshot.
- **Empty-start guard:** a bounded backfill or fresh live start with a failed walk and an empty archive refuses to start unless `ALLOW_EMPTY_BOOK_START=true`.
- **Expired-order metadata:** `MARKET_DATA_ROOT/perpl/checkpoint/expired_orders.json` is written after each window is published and loaded into every seeded book.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md) and [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

### Configuration

- **Binary & code:** `perpl_recorder` (`monte-market-data-recorder`), run as `monte-recorder-perpl.service`. Decoding, book, expiry, seeding, replay, and snapshot verification against the chain (`verify.rs`) live in `crates/market_data/src/perpl/`.
- **Backfill:** run `backfill.py --exchange perpl` or `perpl_recorder` with `END_BLOCK`; parallel ranges, RPC needs, validation, and repairs are in [Perpl backfill](../../operations/data-backfill/perpl.md).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "perpl",
    "binary": "perpl_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "market_id": 10,
        "comment": "PERPL.BTCP"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-perpl` after changing `instruments`.

- **Environment variables:**
  - Exchange contract defaults to Perpl's mainnet deployment unless `PERPL_INSTANCE_ADDRESS` or `INSTANCE_ADDRESS` overrides it.
  - Data is stored under `MARKET_DATA_ROOT/perpl`; `MARKET_DATA_ROOT` is required.

  | Variable | Effect |
  | --- | --- |
  | `RPC_URL` / `HTTP_RPC_URL` | HTTP JSON-RPC endpoint (default `https://rpc.monad.xyz`) |
  | `RPC_WEBSOCKET_URL` / `WS_RPC_URL` | WebSocket endpoint for live wakeups (default `wss://rpc.monad.xyz`) |
  | `PERPL_INSTANCE_ADDRESS` / `INSTANCE_ADDRESS` | Overrides Perpl's mainnet exchange contract address |
  | `CONFIRMATIONS` | Ignored (logged as ignored); the recorder follows finalized blocks |
  | `START_BLOCK` | First block for a bounded backfill (required with `END_BLOCK`); live fallback when nothing is archived |
  | `END_BLOCK` | Final block for a bounded backfill; omitted runs live |
  | `WRITE_START_NS` | Optional inclusive persisted timestamp lower bound |
  | `WRITE_END_NS` | Optional exclusive persisted timestamp upper bound |
  | `SEGMENT_SECONDS` | File rotation interval (default `900`) |
  | `BATCH_BLOCKS` | Blocks per log request (default `100`) |
  | `AVRO_CODEC` | Avro OCF codec |
  | `AVRO_ZSTD_LEVEL` | Optional zstandard compression level, `1`–`22` (default `3`) |
  | `MARKET_DATA_SEGMENT_SPOOL` | Required; `none` to run unregistered on purpose |
  | `MARKET_DATA_RECORDED_INSTRUMENTS` | Required; path of a JSON file (`{"instruments": [...]}`) listing market IDs |
  | `PERPL_SEED_FROM_CHAIN` | Set `false` to seed from the archive only |
  | `ALLOW_EMPTY_BOOK_START` | Set `true` to start a bounded backfill or fresh live run when the chain walk fails and the archive is empty |
  | `RPC_TIMEOUT_SECS` | HTTP/WebSocket RPC timeout |
  | `CLICKHOUSE_URL` | Optional historical log source for bounded backfills |

### Output

```text
MARKET_DATA_ROOT/
  perpl/
    order_events/<market_id>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
    orderbook_snapshots/<market_id>/YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
    checkpoint/expired_orders.json
```

- `<market_id>` is the numeric Perpl market ID; `YYYY/MM/DD` is the segment start in UTC.
- **`expired_orders.json`** holds expired-order metadata; see [Seeding](#seeding).
- **OCF metadata:** follows the [engine's format](../../reference/market-data-spec/onchain-engine.md#ocf-metadata), with `exchange` set to `PERPL`, `instrument` such as `PERPL.MONAUSDP`, and `market` set to the numeric market ID.
- **Schemas:** [perpl_order_event.avsc](../../../crates/market_data/schemas/perpl_order_event.avsc) and [perpl_snapshot.avsc](../../../crates/market_data/schemas/perpl_snapshot.avsc).

::: details Avro Event & Snapshot Schema Summary
- **Order event schema (`perpl_order_event.avsc`):** each row has one `eventType`, common block and log fields, `marketId`, `symbol`, and one event payload. See [Book](#book) for which rows move the book.
- **Snapshot schema (`perpl_snapshot.avsc`):** the full order-by-order book once per minute. Each row has `snapshotTimestampNs`, `marketId`, `symbol`, the last included block and log position, `bids`, and `asks`. Each order carries `orderId`, `accountId`, `orderType`, raw and display price, raw and display lot size, optional expiry block, queue sequence, and the last block and log position that updated it.
:::
