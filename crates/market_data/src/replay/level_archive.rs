//! Replay for venues that archive absolute level changes: Binance, Bitget,
//! Bybit, CDC, Coinbase, Extended, Gate, Kraken, KuCoin, Lighter, OKX,
//! Polymarket, QFEX, and Upbit.
//!
//! Their event streams share one payload union (snapshot, level changes,
//! trade), so one reader serves them all. Each event replays as the live
//! stream carries it: a venue snapshot of aggregate levels in the order the
//! venue sent them, and level changes with the quantity after and nothing
//! else. The feed builds the book from them, as it does live.
//!
//! A venue whose recorder archives a whole book at least every minute
//! (Binance: every partial-depth message, and the diff-depth recorder's minute
//! image) seeds replay from the newest snapshot at or before the start, so
//! the book is whole from the first packet rather than built up from level
//! changes. That snapshot and the events after it replay from before the
//! start.

use super::continuation::ReplayContinuation;
use super::recorded_markets::market_dir_name;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::level_events::{ArchivedTradeSide, Level, LevelChange, is_print};
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use anyhow::{Context, Result, anyhow};
use serde::Deserialize;
use std::path::Path;

use super::{ArchivedSide, collect_packets};
#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

/// Where a venue's event stream differs: the side its trades carry, and what
/// its archived trade type means. Records are read by field name, so each
/// venue's own fields need no layout here.
pub(super) struct LevelArchive {
    pub trade_side: ArchivedTradeSide,
    /// The archived `tradeType` of a trade that printed on the order book,
    /// for a venue whose trade type says whether one did. `None` where it
    /// does not: Lighter archives a `tradeType` of its own, and reading it
    /// as this one would drop its trades.
    pub book_trade_type: Option<&'static str>,
    /// Whether replay starts from the newest archived snapshot at or before
    /// the start. Only for a venue that archives one at least every minute;
    /// one that snapshots only on subscribe would read back to it.
    pub seeds_from_snapshot: bool,
}

/// How far before the start a seed snapshot is looked for: one segment,
/// which a snapshot every minute always reaches. An older one, from before a
/// gap in the recording, would replay the gap as if nothing had happened.
const SEED_LOOKBACK_NS: i64 = 15 * 60 * 1_000_000_000;

/// Load packets for a single-category venue whose segments live under
/// `<market_data_root>/<venue_dir>/events/<market_dir>/`.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_venue_events_packets(
    archive: &LevelArchive,
    market_data_root: &Path,
    venue_dir: &str,
    venue_label: &str,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let events = market_data_root.join(venue_dir).join("events");
    let dir = market_dir_name(&events, instrument.as_str())?.ok_or_else(|| {
        anyhow!(
            "no {venue_label} market recorded under {} for instrument {instrument}",
            events.display()
        )
    })?;
    load_level_packets(
        archive,
        &events.join(dir),
        instrument,
        start_ns,
        end_ns,
        require_end_coverage,
        continuation,
        #[cfg(feature = "profiling")]
        profile,
    )
}

/// Each event replays on its own, so a chunk needs nothing parsed from the
/// one before it; the continuation only keeps the segments chunks share.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_level_packets(
    archive: &LevelArchive,
    partition_root: &Path,
    instrument: &InstrumentId,
    start_ns: Timestamp,
    end_ns: Timestamp,
    require_end_coverage: bool,
    continuation: Option<&mut ReplayContinuation>,
    #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
) -> Result<Vec<MarketDataPacket>> {
    let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
    let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
    #[cfg(feature = "profiling")]
    let avro_start = replay_profile_start(profile.as_deref());
    // A continuing replay's book already holds everything before this window.
    let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
    let mut transient = Segments::transient();
    let segments = match continuation {
        Some(state) => state.segments(),
        None => &mut transient,
    };
    let start_ns = if archive.seeds_from_snapshot && !continuing {
        newest_snapshot_ns(partition_root, segments, start_ns)?.unwrap_or(start_ns)
    } else {
        start_ns
    };
    let paths = discover_avro_files(partition_root, start_ns, end_ns)?;
    if require_end_coverage {
        ensure_partition_covers_end(partition_root, &paths, end_ns, instrument.as_str())?;
    }
    segments.retain(&paths);
    let mut events = Vec::new();
    for path in &paths {
        read_events(archive, segments.rows(path)?, start_ns, end_ns, &mut events);
    }
    #[cfg(feature = "profiling")]
    record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

    collect_packets(
        events,
        |event| event.timestamp_ns,
        end_ns,
        |event| event.into_updates(instrument.clone()),
        #[cfg(feature = "profiling")]
        profile.as_deref_mut(),
    )
}

/// The receive time of the newest archived snapshot at or before `start_ns`,
/// within [`SEED_LOOKBACK_NS`] of it.
fn newest_snapshot_ns(
    partition_root: &Path,
    segments: &mut Segments,
    start_ns: i64,
) -> Result<Option<i64>> {
    let earliest_ns = start_ns.saturating_sub(SEED_LOOKBACK_NS);
    // Read back from the newest segment and stop at the first that holds a
    // snapshot. Segments of one partition do not overlap in time and come
    // sorted, so no earlier one can hold a newer snapshot. The lookback spans
    // a segment boundary, but a recorder writing an image every minute leaves
    // one in the segment the start is in, so the segment before it is reached
    // only when the start lands in the moment before that image or the
    // recorder was out of sync across the boundary. Reading it regardless
    // decoded a whole segment that `Segments::retain` then dropped.
    for path in discover_avro_files(partition_root, earliest_ns, start_ns.saturating_add(1))?
        .iter()
        .rev()
    {
        let newest = segments
            .rows::<ArchivedRecord>(path)?
            .iter()
            .filter(|record| {
                matches!(record.payload, ArchivedPayload::Snapshot { .. })
                    && (earliest_ns..=start_ns).contains(&record.received_timestamp_ns)
            })
            .map(|record| record.received_timestamp_ns)
            .max();
        if newest.is_some() {
            return Ok(newest);
        }
    }
    Ok(None)
}

#[derive(Clone, Debug)]
pub(crate) struct LevelEvent {
    pub(crate) timestamp_ns: i64,
    /// See [`super::venue_time`].
    pub(crate) venue_timestamp_ns: Option<i64>,
    pub(crate) kind: LevelEventKind,
}

#[derive(Clone, Debug)]
pub(crate) enum LevelEventKind {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        /// The aggressor side.
        side: Side,
        price: f64,
        size: f64,
        /// Whether the venue's archived trade type says the trade printed on
        /// the order book. True for an archive that carries no trade type.
        book_trade: bool,
    },
}

impl LevelEvent {
    /// The updates a live consumer builds from the same event's live stream
    /// envelope (`LevelPayload::live_updates`).
    pub(crate) fn into_updates(self, instrument: InstrumentId) -> Result<Vec<MarketDataUpdate>> {
        let timestamp =
            Timestamp::try_from(self.timestamp_ns).context("market-data timestamp is negative")?;
        let venue_timestamp_ns = self.venue_timestamp_ns;
        let mut updates = self.updates(timestamp, instrument)?;
        super::mark_venue_time(&mut updates, venue_timestamp_ns);
        Ok(updates)
    }

    fn updates(
        self,
        timestamp: Timestamp,
        instrument: InstrumentId,
    ) -> Result<Vec<MarketDataUpdate>> {
        match self.kind {
            LevelEventKind::Snapshot { bids, asks } => Ok(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(timestamp, instrument, feed_levels(bids), feed_levels(asks)),
            )]),
            LevelEventKind::L2Update { changes } => {
                if changes.is_empty() {
                    return Ok(Vec::new());
                }
                let updates = changes
                    .into_iter()
                    .map(|change| {
                        BookUpdate::new(timestamp, change.side, change.price, 0.0, change.size)
                    })
                    .collect::<Vec<_>>();
                Ok(vec![MarketDataUpdate::multi_level_book_update(
                    instrument,
                    MultiLevelBookUpdate::new(timestamp, updates),
                )])
            }
            LevelEventKind::Trade {
                price,
                size,
                book_trade,
                ..
            } if !is_print(price, size) || !book_trade => Ok(Vec::new()),
            LevelEventKind::Trade {
                side, price, size, ..
            } => Ok(vec![MarketDataUpdate::trade_update(
                instrument,
                TradeUpdate::new(timestamp, side, price, size),
            )]),
        }
    }
}

fn feed_levels(levels: Vec<Level>) -> Vec<FeedBookLevel> {
    levels
        .into_iter()
        .map(|level| FeedBookLevel::aggregate(level.price, level.size))
        .collect()
}

/// An archived record, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedRecord {
    received_timestamp_ns: i64,
    /// The venue's time for the event; see [`super::venue_time`].
    timestamp_ns: i64,
    payload: ArchivedPayload,
}

/// The payload union, read by branch index: snapshot, level changes, trade.
#[derive(Deserialize)]
enum ArchivedPayload {
    Snapshot {
        bids: Vec<ArchivedLevel>,
        asks: Vec<ArchivedLevel>,
    },
    L2Update {
        changes: Vec<ArchivedLevelChange>,
    },
    Trade {
        side: ArchivedSide,
        price: f64,
        size: f64,
        /// The venue's own trade type, which only
        /// [`LevelArchive::book_trade_type`] gives a meaning.
        #[serde(rename = "tradeType", default)]
        trade_type: Option<ArchivedTradeType>,
    },
}

/// How much of an archived `tradeType` is held inline. Every value a venue
/// sends is far shorter; a longer one cannot equal a venue's own value, and
/// [`ArchivedTradeType::matches`] says so from the length alone.
const TRADE_TYPE_BYTES: usize = 24;

/// An archived `tradeType`, held inline so that reading one allocates
/// nothing.
#[derive(Clone, Copy)]
pub(super) struct ArchivedTradeType {
    len: usize,
    bytes: [u8; TRADE_TYPE_BYTES],
}

impl ArchivedTradeType {
    pub(super) fn matches(&self, expected: &str) -> bool {
        self.len == expected.len()
            && self.len <= TRADE_TYPE_BYTES
            && self.bytes[..self.len] == *expected.as_bytes()
    }
}

impl<'de> Deserialize<'de> for ArchivedTradeType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct TradeTypeVisitor;
        impl serde::de::Visitor<'_> for TradeTypeVisitor {
            type Value = ArchivedTradeType;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an archived trade type")
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                let mut bytes = [0; TRADE_TYPE_BYTES];
                let kept = value.len().min(TRADE_TYPE_BYTES);
                bytes[..kept].copy_from_slice(&value.as_bytes()[..kept]);
                Ok(ArchivedTradeType {
                    len: value.len(),
                    bytes,
                })
            }
        }
        deserializer.deserialize_str(TradeTypeVisitor)
    }
}

#[derive(Deserialize)]
struct ArchivedLevel {
    price: f64,
    size: f64,
}

#[derive(Deserialize)]
struct ArchivedLevelChange {
    side: ArchivedSide,
    price: f64,
    size: f64,
}

fn read_events(
    archive: &LevelArchive,
    records: &[ArchivedRecord],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<LevelEvent>,
) {
    for record in records {
        // Replay runs on receive time: the clock a live strategy saw,
        // rather than an exchange clock that can lag or jump.
        let timestamp_ns = record.received_timestamp_ns;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            continue;
        }
        events.push(LevelEvent {
            timestamp_ns,
            venue_timestamp_ns: super::venue_time(record.timestamp_ns, timestamp_ns),
            kind: event_kind(archive, &record.payload),
        });
    }
}

fn event_kind(archive: &LevelArchive, payload: &ArchivedPayload) -> LevelEventKind {
    match payload {
        ArchivedPayload::Snapshot { bids, asks } => LevelEventKind::Snapshot {
            bids: levels(bids),
            asks: levels(asks),
        },
        ArchivedPayload::L2Update { changes } => LevelEventKind::L2Update {
            changes: changes
                .iter()
                .map(|change| LevelChange {
                    side: change.side.into(),
                    price: change.price,
                    size: change.size,
                })
                .collect(),
        },
        ArchivedPayload::Trade {
            side,
            price,
            size,
            trade_type,
        } => LevelEventKind::Trade {
            side: archive.trade_side.aggressor_side((*side).into()),
            price: *price,
            size: *size,
            book_trade: match archive.book_trade_type {
                Some(expected) => trade_type.is_none_or(|kind| kind.matches(expected)),
                None => true,
            },
        },
    }
}

fn levels(levels: &[ArchivedLevel]) -> Vec<Level> {
    levels
        .iter()
        .map(|level| Level {
            price: level.price,
            size: level.size,
        })
        .collect()
}

#[cfg(test)]
#[path = "level_archive_tests.rs"]
mod tests;
