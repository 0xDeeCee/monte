//! Bybit V5 Market Data SBE (Simple Binary Encoding) decoder.
//!
//! Decodes binary frames from Bybit's MMWS SBE public streams
//! (`wss://{MMWS url}/v5/public-sbe/spot` and `/linear`) per Bybit's
//! `quote.sbe` XML schema (`schemaId = 1`, little-endian):
//!
//! - `BestOBRpiEvent` (`templateId = 20000`, topic `ob.rpi.1.sbe.<symbol>`):
//!   Level-1 BBO. Only the normal (non-RPI) bid/ask fields are emitted because
//!   RPI liquidity is not accessible to API orders.
//! - `OBL50Event` (`templateId = 20001`, topic `ob.50.sbe.<symbol>`):
//!   50-level orderbook snapshot (`pkgType = 0`) and delta (`pkgType = 1`).
//! - `PublicTradeEvent` (`templateId = 20002`, topic `publicTrade.sbe.<symbol>`):
//!   Public trade batch with microsecond fill timestamps.
//!
//! Exponents follow Bybit's official SBE market-data examples (`bbo`,
//! `level-50`): positive exponents denote decimal places (`mantissa / 10^exp`),
//! negative exponents scale up (`mantissa * 10^(-exp)`).

use super::{BybitTradeExtra, VENUE};
use crate::level_events::Level;
use crate::recorder_common::timestamp_us_to_ns;
use anyhow::{Context, Result, bail, ensure};
use monte_core::Side;

const HEADER_LEN: usize = 8;
const MARKET_SCHEMA_ID: u16 = 1;

const TEMPLATE_BEST_OB_RPI: u16 = 20000;
const TEMPLATE_OB_L50: u16 = 20001;
const TEMPLATE_PUBLIC_TRADE: u16 = 20002;

const BEST_OB_RPI_MIN_BLOCK_LEN: usize = 12 * 8 + 2; // 98 bytes
const OB_L50_MIN_BLOCK_LEN: usize = 4 * 8 + 2 + 1; // 35 bytes
const PUBLIC_TRADE_MIN_BLOCK_LEN: usize = 8 + 2; // 10 bytes

const LEVEL_ENTRY_MIN_BLOCK_LEN: usize = 16; // price(i64) + size(i64)
const TRADE_ENTRY_MIN_BLOCK_LEN: usize = 35; // 4 * i64 + 3 * u8

const PKG_TYPE_SNAPSHOT: u8 = 0;
const PKG_TYPE_DELTA: u8 = 1;

const SIDE_BUY: u8 = 1;
const SIDE_SELL: u8 = 2;

const BOOL_FALSE: u8 = 0;
const BOOL_TRUE: u8 = 1;
const BOOL_NON_REPRESENTABLE: u8 = 254;
const BOOL_NULL: u8 = u8::MAX;

pub(super) enum SbeMessage {
    Orderbook(SbeOrderbook),
    Trades(SbeTrades),
}

pub(super) struct SbeOrderbook {
    pub(super) symbol: String,
    pub(super) depth: u16,
    pub(super) snapshot: bool,
    pub(super) timestamp_ns: i64,
    pub(super) seq: i64,
    pub(super) update_id: i64,
    pub(super) bids: Vec<Level>,
    pub(super) asks: Vec<Level>,
}

pub(super) struct SbeTrades {
    pub(super) symbol: String,
    pub(super) trades: Vec<SbeTrade>,
}

pub(super) struct SbeTrade {
    pub(super) timestamp_ns: i64,
    pub(super) seq: i64,
    pub(super) side: Side,
    pub(super) price: f64,
    pub(super) size: f64,
    pub(super) trade_id: String,
    pub(super) extra: BybitTradeExtra,
}

/// Decodes one Bybit market-data SBE binary WebSocket frame.
pub(super) fn decode_market_message(bytes: &[u8]) -> Result<SbeMessage> {
    let mut reader = Reader::new(bytes);
    let block_length = usize::from(reader.read_u16("messageHeader.blockLength")?);
    let template_id = reader.read_u16("messageHeader.templateId")?;
    let schema_id = reader.read_u16("messageHeader.schemaId")?;
    let _version = reader.read_u16("messageHeader.version")?;
    ensure!(
        schema_id == MARKET_SCHEMA_ID,
        "unexpected Bybit SBE schemaId {schema_id} (expected {MARKET_SCHEMA_ID})"
    );
    match template_id {
        TEMPLATE_BEST_OB_RPI => decode_best_ob_rpi(&mut reader, block_length),
        TEMPLATE_OB_L50 => decode_ob_l50(&mut reader, block_length),
        TEMPLATE_PUBLIC_TRADE => decode_public_trade(&mut reader, block_length),
        other => bail!("unsupported Bybit SBE templateId {other}"),
    }
}

fn decode_best_ob_rpi(reader: &mut Reader<'_>, block_length: usize) -> Result<SbeMessage> {
    ensure!(
        block_length >= BEST_OB_RPI_MIN_BLOCK_LEN,
        "Bybit BestOBRpiEvent blockLength {block_length} < {BEST_OB_RPI_MIN_BLOCK_LEN}"
    );
    let ts = reader.read_i64("BestOBRpiEvent.ts")?;
    let seq = reader.read_i64("BestOBRpiEvent.seq")?;
    let cts = reader.read_i64("BestOBRpiEvent.cts")?;
    let update_id = reader.read_i64("BestOBRpiEvent.u")?;
    let ask_normal_price = reader.read_i64("BestOBRpiEvent.askNormalPrice")?;
    let ask_normal_size = reader.read_i64("BestOBRpiEvent.askNormalSize")?;
    let _ask_rpi_price = reader.read_i64("BestOBRpiEvent.askRpiPrice")?;
    let _ask_rpi_size = reader.read_i64("BestOBRpiEvent.askRpiSize")?;
    let bid_normal_price = reader.read_i64("BestOBRpiEvent.bidNormalPrice")?;
    let bid_normal_size = reader.read_i64("BestOBRpiEvent.bidNormalSize")?;
    let _bid_rpi_price = reader.read_i64("BestOBRpiEvent.bidRpiPrice")?;
    let _bid_rpi_size = reader.read_i64("BestOBRpiEvent.bidRpiSize")?;
    let price_exp = reader.read_i8("BestOBRpiEvent.priceExponent")?;
    let size_exp = reader.read_i8("BestOBRpiEvent.sizeExponent")?;
    reader.advance_to(HEADER_LEN + block_length, "BestOBRpiEvent body")?;
    let symbol = reader.read_var_string8("BestOBRpiEvent.symbol")?;

    let mut bids = Vec::with_capacity(1);
    if bid_normal_price > 0 && bid_normal_size > 0 {
        bids.push(Level {
            price: apply_exponent(bid_normal_price, price_exp)?,
            size: apply_exponent(bid_normal_size, size_exp)?,
        });
    }
    let mut asks = Vec::with_capacity(1);
    if ask_normal_price > 0 && ask_normal_size > 0 {
        asks.push(Level {
            price: apply_exponent(ask_normal_price, price_exp)?,
            size: apply_exponent(ask_normal_size, size_exp)?,
        });
    }
    let timestamp_ns = decode_timestamp_us(cts, ts, "BestOBRpiEvent")?;
    Ok(SbeMessage::Orderbook(SbeOrderbook {
        symbol,
        depth: 1,
        snapshot: true,
        timestamp_ns,
        seq,
        update_id,
        bids,
        asks,
    }))
}

fn decode_ob_l50(reader: &mut Reader<'_>, block_length: usize) -> Result<SbeMessage> {
    ensure!(
        block_length >= OB_L50_MIN_BLOCK_LEN,
        "Bybit OBL50Event blockLength {block_length} < {OB_L50_MIN_BLOCK_LEN}"
    );
    let ts = reader.read_i64("OBL50Event.ts")?;
    let seq = reader.read_i64("OBL50Event.seq")?;
    let cts = reader.read_i64("OBL50Event.cts")?;
    let update_id = reader.read_i64("OBL50Event.u")?;
    let price_exp = reader.read_i8("OBL50Event.priceExponent")?;
    let size_exp = reader.read_i8("OBL50Event.sizeExponent")?;
    let pkg_type = reader.read_u8("OBL50Event.pkgType")?;
    let snapshot = match pkg_type {
        PKG_TYPE_SNAPSHOT => true,
        PKG_TYPE_DELTA => false,
        other => bail!("unsupported Bybit OBL50Event pkgType {other}"),
    };
    reader.advance_to(HEADER_LEN + block_length, "OBL50Event body")?;

    let asks = read_level_group(reader, price_exp, size_exp, "OBL50Event.asks")?;
    let bids = read_level_group(reader, price_exp, size_exp, "OBL50Event.bids")?;
    let symbol = reader.read_var_string8("OBL50Event.symbol")?;
    let timestamp_ns = decode_timestamp_us(cts, ts, "OBL50Event")?;

    Ok(SbeMessage::Orderbook(SbeOrderbook {
        symbol,
        depth: 50,
        snapshot,
        timestamp_ns,
        seq,
        update_id,
        bids,
        asks,
    }))
}

fn decode_public_trade(reader: &mut Reader<'_>, block_length: usize) -> Result<SbeMessage> {
    ensure!(
        block_length >= PUBLIC_TRADE_MIN_BLOCK_LEN,
        "Bybit PublicTradeEvent blockLength {block_length} < {PUBLIC_TRADE_MIN_BLOCK_LEN}"
    );
    let ts = reader.read_i64("PublicTradeEvent.ts")?;
    let price_exp = reader.read_i8("PublicTradeEvent.priceExponent")?;
    let size_exp = reader.read_i8("PublicTradeEvent.sizeExponent")?;
    reader.advance_to(HEADER_LEN + block_length, "PublicTradeEvent body")?;

    let group_block_len = usize::from(reader.read_u16("PublicTradeEvent.tradeItems.blockLength")?);
    let count = usize::from(reader.read_u16("PublicTradeEvent.tradeItems.numInGroup")?);
    ensure!(
        group_block_len >= TRADE_ENTRY_MIN_BLOCK_LEN,
        "Bybit PublicTradeEvent tradeItems blockLength {group_block_len} < {TRADE_ENTRY_MIN_BLOCK_LEN}"
    );
    let mut trades = Vec::with_capacity(count.min(reader.remaining() / group_block_len));
    for _ in 0..count {
        let entry_start = reader.offset;
        let fill_time = reader.read_i64("tradeItems.fillTime")?;
        let price_m = reader.read_i64("tradeItems.price")?;
        let size_m = reader.read_i64("tradeItems.size")?;
        ensure!(
            price_m != i64::MIN && size_m != i64::MIN,
            "Bybit SBE PublicTradeEvent contains null int64 sentinel"
        );
        let seq = reader.read_i64("tradeItems.seq")?;
        let side = decode_side(reader.read_u8("tradeItems.side")?)?;
        let block_trade = decode_bool_enum(reader.read_u8("tradeItems.isBlockTrade")?)?;
        let rpi = decode_bool_enum(reader.read_u8("tradeItems.isRPI")?)?;
        let entry_end = entry_start
            .checked_add(group_block_len)
            .context("Bybit SBE tradeItems entry offset overflow")?;
        reader.advance_to(entry_end, "tradeItems entry")?;
        let trade_id = reader.read_var_string8("tradeItems.execId")?;

        trades.push(SbeTrade {
            timestamp_ns: decode_timestamp_us(fill_time, ts, "PublicTradeEvent")?,
            seq,
            side,
            price: apply_exponent(price_m, price_exp)?,
            size: apply_exponent(size_m, size_exp)?,
            trade_id,
            extra: BybitTradeExtra {
                tick_direction: None,
                block_trade,
                rpi,
            },
        });
    }
    let symbol = reader.read_var_string8("PublicTradeEvent.symbol")?;
    Ok(SbeMessage::Trades(SbeTrades { symbol, trades }))
}

fn read_level_group(
    reader: &mut Reader<'_>,
    price_exp: i8,
    size_exp: i8,
    label: &str,
) -> Result<Vec<Level>> {
    let group_block_len = usize::from(reader.read_u16(label)?);
    let count = usize::from(reader.read_u16(label)?);
    ensure!(
        group_block_len >= LEVEL_ENTRY_MIN_BLOCK_LEN,
        "Bybit {label} blockLength {group_block_len} < {LEVEL_ENTRY_MIN_BLOCK_LEN}"
    );
    let mut levels = Vec::with_capacity(count.min(reader.remaining() / group_block_len));
    for _ in 0..count {
        let entry_start = reader.offset;
        let price_m = reader.read_i64(label)?;
        let size_m = reader.read_i64(label)?;
        ensure!(
            price_m > 0,
            "Bybit SBE {label} price mantissa must be positive, got {price_m}"
        );
        ensure!(
            size_m >= 0,
            "Bybit SBE {label} size mantissa must be non-negative, got {size_m}"
        );
        let entry_end = entry_start
            .checked_add(group_block_len)
            .with_context(|| format!("Bybit SBE {label} entry offset overflow"))?;
        reader.advance_to(entry_end, label)?;
        levels.push(Level {
            price: apply_exponent(price_m, price_exp)?,
            size: apply_exponent(size_m, size_exp)?,
        });
    }
    Ok(levels)
}

fn decode_timestamp_us(primary: i64, fallback: i64, label: &str) -> Result<i64> {
    let raw = if primary > 0 { primary } else { fallback };
    ensure!(
        raw > 0,
        "Bybit SBE {label} timestamp must be positive, got primary={primary} fallback={fallback}"
    );
    timestamp_us_to_ns(VENUE, raw)
}

fn decode_side(code: u8) -> Result<Side> {
    match code {
        SIDE_BUY => Ok(Side::Buy),
        SIDE_SELL => Ok(Side::Sell),
        other => bail!("unsupported Bybit SBE trade side {other}"),
    }
}

fn decode_bool_enum(code: u8) -> Result<Option<bool>> {
    match code {
        BOOL_FALSE => Ok(Some(false)),
        BOOL_TRUE => Ok(Some(true)),
        BOOL_NON_REPRESENTABLE | BOOL_NULL => Ok(None),
        other => bail!("unsupported Bybit SBE BoolEnum value {other}"),
    }
}

fn apply_exponent(mantissa: i64, exponent: i8) -> Result<f64> {
    let scale = 10_f64.powi(i32::from(exponent.unsigned_abs()));
    let value = if exponent >= 0 {
        (mantissa as f64) / scale
    } else {
        (mantissa as f64) * scale
    };
    if !value.is_finite() {
        bail!("non-finite Bybit SBE decimal: mantissa={mantissa} exponent={exponent}");
    }
    Ok(value)
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn take(&mut self, len: usize, label: &str) -> Result<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .with_context(|| format!("Bybit SBE offset overflow reading {label}"))?;
        ensure!(
            end <= self.bytes.len(),
            "truncated Bybit SBE frame reading {label}: need {end} bytes, have {}",
            self.bytes.len()
        );
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    fn advance_to(&mut self, target: usize, label: &str) -> Result<()> {
        ensure!(
            target >= self.offset && target <= self.bytes.len(),
            "invalid Bybit SBE block boundary for {label}: offset={} target={} len={}",
            self.offset,
            target,
            self.bytes.len()
        );
        self.offset = target;
        Ok(())
    }

    fn read_u8(&mut self, label: &str) -> Result<u8> {
        Ok(self.take(1, label)?[0])
    }

    fn read_i8(&mut self, label: &str) -> Result<i8> {
        Ok(self.take(1, label)?[0] as i8)
    }

    fn read_u16(&mut self, label: &str) -> Result<u16> {
        let slice = self.take(2, label)?;
        Ok(u16::from_le_bytes([slice[0], slice[1]]))
    }

    fn read_i64(&mut self, label: &str) -> Result<i64> {
        let slice = self.take(8, label)?;
        Ok(i64::from_le_bytes(slice.try_into().unwrap()))
    }

    fn read_var_string8(&mut self, label: &str) -> Result<String> {
        let len = usize::from(self.read_u8(label)?);
        let slice = self.take(len, label)?;
        let text = std::str::from_utf8(slice)
            .with_context(|| format!("invalid UTF-8 in Bybit SBE {label}"))?;
        Ok(text.to_owned())
    }
}

#[cfg(test)]
pub(super) mod test_encode {
    use super::*;

    fn push_header(buf: &mut Vec<u8>, block_length: u16, template_id: u16) {
        buf.extend_from_slice(&block_length.to_le_bytes());
        buf.extend_from_slice(&template_id.to_le_bytes());
        buf.extend_from_slice(&MARKET_SCHEMA_ID.to_le_bytes());
        buf.extend_from_slice(&0_u16.to_le_bytes());
    }

    fn push_var_string8(buf: &mut Vec<u8>, value: &str) {
        buf.push(u8::try_from(value.len()).expect("varString8 length"));
        buf.extend_from_slice(value.as_bytes());
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::bybit) fn best_ob_rpi(
        ts_us: i64,
        seq: i64,
        cts_us: i64,
        update_id: i64,
        ask_normal: (i64, i64),
        ask_rpi: (i64, i64),
        bid_normal: (i64, i64),
        bid_rpi: (i64, i64),
        price_exp: i8,
        size_exp: i8,
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(
            &mut buf,
            BEST_OB_RPI_MIN_BLOCK_LEN as u16,
            TEMPLATE_BEST_OB_RPI,
        );
        for value in [
            ts_us,
            seq,
            cts_us,
            update_id,
            ask_normal.0,
            ask_normal.1,
            ask_rpi.0,
            ask_rpi.1,
            bid_normal.0,
            bid_normal.1,
            bid_rpi.0,
            bid_rpi.1,
        ] {
            buf.extend_from_slice(&value.to_le_bytes());
        }
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        push_var_string8(&mut buf, symbol);
        buf
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::bybit) fn ob_l50(
        ts_us: i64,
        seq: i64,
        cts_us: i64,
        update_id: i64,
        price_exp: i8,
        size_exp: i8,
        snapshot: bool,
        asks: &[(i64, i64)],
        bids: &[(i64, i64)],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(&mut buf, OB_L50_MIN_BLOCK_LEN as u16, TEMPLATE_OB_L50);
        for value in [ts_us, seq, cts_us, update_id] {
            buf.extend_from_slice(&value.to_le_bytes());
        }
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        buf.push(if snapshot {
            PKG_TYPE_SNAPSHOT
        } else {
            PKG_TYPE_DELTA
        });
        for group in [asks, bids] {
            buf.extend_from_slice(&(LEVEL_ENTRY_MIN_BLOCK_LEN as u16).to_le_bytes());
            buf.extend_from_slice(&(group.len() as u16).to_le_bytes());
            for &(price, size) in group {
                buf.extend_from_slice(&price.to_le_bytes());
                buf.extend_from_slice(&size.to_le_bytes());
            }
        }
        push_var_string8(&mut buf, symbol);
        buf
    }

    pub(in crate::bybit) struct TradeSpec<'a> {
        pub(in crate::bybit) fill_time_us: i64,
        pub(in crate::bybit) price: i64,
        pub(in crate::bybit) size: i64,
        pub(in crate::bybit) seq: i64,
        pub(in crate::bybit) side: Side,
        pub(in crate::bybit) block_trade: Option<bool>,
        pub(in crate::bybit) rpi: Option<bool>,
        pub(in crate::bybit) exec_id: &'a str,
    }

    pub(in crate::bybit) fn public_trade(
        ts_us: i64,
        price_exp: i8,
        size_exp: i8,
        trades: &[TradeSpec<'_>],
        symbol: &str,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        push_header(
            &mut buf,
            PUBLIC_TRADE_MIN_BLOCK_LEN as u16,
            TEMPLATE_PUBLIC_TRADE,
        );
        buf.extend_from_slice(&ts_us.to_le_bytes());
        buf.push(price_exp as u8);
        buf.push(size_exp as u8);
        buf.extend_from_slice(&(TRADE_ENTRY_MIN_BLOCK_LEN as u16).to_le_bytes());
        buf.extend_from_slice(&(trades.len() as u16).to_le_bytes());
        for trade in trades {
            buf.extend_from_slice(&trade.fill_time_us.to_le_bytes());
            buf.extend_from_slice(&trade.price.to_le_bytes());
            buf.extend_from_slice(&trade.size.to_le_bytes());
            buf.extend_from_slice(&trade.seq.to_le_bytes());
            buf.push(match trade.side {
                Side::Buy => SIDE_BUY,
                Side::Sell => SIDE_SELL,
            });
            buf.push(match trade.block_trade {
                Some(false) => BOOL_FALSE,
                Some(true) => BOOL_TRUE,
                None => BOOL_NON_REPRESENTABLE,
            });
            buf.push(match trade.rpi {
                Some(false) => BOOL_FALSE,
                Some(true) => BOOL_TRUE,
                None => BOOL_NON_REPRESENTABLE,
            });
            push_var_string8(&mut buf, trade.exec_id);
        }
        push_var_string8(&mut buf, symbol);
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::test_encode::{self, TradeSpec};
    use super::*;

    #[test]
    fn decodes_best_ob_rpi_and_ignores_rpi_levels() {
        let frame = test_encode::best_ob_rpi(
            1_757_497_309_814_000,
            1_808_827_611,
            1_757_497_309_030_123,
            312,
            (10_603_425, 776_935),
            (10_603_400, 999_999),
            (10_602_500, 20_000),
            (10_602_600, 888_888),
            2,
            6,
            "BTCUSDT",
        );
        let SbeMessage::Orderbook(ob) = decode_market_message(&frame).unwrap() else {
            panic!("expected orderbook");
        };
        assert_eq!(ob.symbol, "BTCUSDT");
        assert_eq!(ob.depth, 1);
        assert!(ob.snapshot);
        assert_eq!(ob.timestamp_ns, 1_757_497_309_030_123_000);
        assert_eq!(ob.seq, 1_808_827_611);
        assert_eq!(ob.update_id, 312);
        assert_eq!(
            ob.bids,
            vec![Level {
                price: 106_025.0,
                size: 0.02
            }]
        );
        assert_eq!(
            ob.asks,
            vec![Level {
                price: 106_034.25,
                size: 0.776935
            }]
        );
    }

    #[test]
    fn best_ob_rpi_omits_empty_normal_side() {
        let frame = test_encode::best_ob_rpi(
            100,
            1,
            0,
            1,
            (0, 0),
            (100, 50),
            (10_000, 500),
            (0, 0),
            2,
            2,
            "MONUSDT",
        );
        let SbeMessage::Orderbook(ob) = decode_market_message(&frame).unwrap() else {
            panic!("expected orderbook");
        };
        assert_eq!(ob.timestamp_ns, 100_000);
        assert_eq!(ob.bids.len(), 1);
        assert!(ob.asks.is_empty());
    }

    #[test]
    fn decodes_ob_l50_snapshot_and_delta() {
        let frame = test_encode::ob_l50(
            2_000_000,
            42,
            1_999_500,
            7,
            2,
            3,
            false,
            &[(10_100, 0), (10_150, 2_500)],
            &[(10_000, 1_250)],
            "ETHUSDT",
        );
        let SbeMessage::Orderbook(ob) = decode_market_message(&frame).unwrap() else {
            panic!("expected orderbook");
        };
        assert_eq!(ob.symbol, "ETHUSDT");
        assert_eq!(ob.depth, 50);
        assert!(!ob.snapshot);
        assert_eq!(ob.timestamp_ns, 1_999_500_000);
        assert_eq!(ob.seq, 42);
        assert_eq!(ob.update_id, 7);
        assert_eq!(
            ob.asks,
            vec![
                Level {
                    price: 101.0,
                    size: 0.0
                },
                Level {
                    price: 101.5,
                    size: 2.5
                }
            ]
        );
        assert_eq!(
            ob.bids,
            vec![Level {
                price: 100.0,
                size: 1.25
            }]
        );
    }

    #[test]
    fn decodes_public_trade_batch() {
        let frame = test_encode::public_trade(
            3_000_000,
            4,
            -1,
            &[
                TradeSpec {
                    fill_time_us: 2_999_900,
                    price: 2_001,
                    size: 5,
                    seq: 10,
                    side: Side::Buy,
                    block_trade: Some(false),
                    rpi: Some(true),
                    exec_id: "t-1",
                },
                TradeSpec {
                    fill_time_us: 0,
                    price: 2_002,
                    size: 3,
                    seq: 11,
                    side: Side::Sell,
                    block_trade: None,
                    rpi: Some(false),
                    exec_id: "t-2",
                },
            ],
            "DOGEUSDT",
        );
        let SbeMessage::Trades(batch) = decode_market_message(&frame).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(batch.symbol, "DOGEUSDT");
        assert_eq!(batch.trades.len(), 2);
        assert_eq!(batch.trades[0].timestamp_ns, 2_999_900_000);
        assert_eq!(batch.trades[0].price, 0.2001);
        assert_eq!(batch.trades[0].size, 50.0);
        assert_eq!(batch.trades[0].seq, 10);
        assert_eq!(batch.trades[0].side, Side::Buy);
        assert_eq!(batch.trades[0].trade_id, "t-1");
        assert_eq!(batch.trades[0].extra.block_trade, Some(false));
        assert_eq!(batch.trades[0].extra.rpi, Some(true));
        assert_eq!(batch.trades[0].extra.tick_direction, None);

        assert_eq!(batch.trades[1].timestamp_ns, 3_000_000_000);
        assert_eq!(batch.trades[1].side, Side::Sell);
        assert_eq!(batch.trades[1].extra.block_trade, None);
        assert_eq!(batch.trades[1].extra.rpi, Some(false));
    }

    #[test]
    fn respects_forward_compatible_block_lengths() {
        let mut frame = test_encode::ob_l50(
            1000,
            1,
            1000,
            1,
            2,
            2,
            true,
            &[(10_100, 100)],
            &[(10_000, 200)],
            "BTCUSDT",
        );
        // Add 4 trailing extension bytes to the root block and bump blockLength.
        let new_block_len = (OB_L50_MIN_BLOCK_LEN as u16) + 4;
        frame[0..2].copy_from_slice(&new_block_len.to_le_bytes());
        let insert_at = HEADER_LEN + OB_L50_MIN_BLOCK_LEN;
        frame.splice(insert_at..insert_at, [0xAA, 0xBB, 0xCC, 0xDD]);
        let SbeMessage::Orderbook(ob) = decode_market_message(&frame).unwrap() else {
            panic!("expected orderbook");
        };
        assert_eq!(ob.symbol, "BTCUSDT");
        assert_eq!(ob.asks.len(), 1);
        assert_eq!(ob.bids.len(), 1);
    }

    #[test]
    fn rejects_invalid_schema_template_and_truncation() {
        assert!(decode_market_message(&[0; 4]).is_err());

        let mut bad_schema = test_encode::ob_l50(1, 1, 1, 1, 2, 2, true, &[], &[], "BTCUSDT");
        bad_schema[4..6].copy_from_slice(&99_u16.to_le_bytes());
        assert!(decode_market_message(&bad_schema).is_err());

        let mut bad_template = test_encode::ob_l50(1, 1, 1, 1, 2, 2, true, &[], &[], "BTCUSDT");
        bad_template[2..4].copy_from_slice(&29999_u16.to_le_bytes());
        assert!(decode_market_message(&bad_template).is_err());
    }

    #[test]
    fn decodes_ob_l50_snapshot_and_validates_levels_and_pkg_type() {
        let snap = test_encode::ob_l50(
            5_000,
            10,
            0,
            1,
            2,
            2,
            true,
            &[(10_100, 100)],
            &[(10_000, 200)],
            "BTCUSDT",
        );
        let SbeMessage::Orderbook(ob) = decode_market_message(&snap).unwrap() else {
            panic!("expected orderbook");
        };
        assert!(ob.snapshot);
        assert_eq!(ob.timestamp_ns, 5_000_000);

        let mut bad_pkg = snap.clone();
        bad_pkg[HEADER_LEN + 34] = 9;
        assert!(decode_market_message(&bad_pkg).is_err());

        let zero_price =
            test_encode::ob_l50(5_000, 10, 5_000, 1, 2, 2, true, &[(0, 100)], &[], "BTCUSDT");
        assert!(decode_market_message(&zero_price).is_err());

        let neg_price = test_encode::ob_l50(
            5_000,
            10,
            5_000,
            1,
            2,
            2,
            true,
            &[(i64::MIN, 100)],
            &[],
            "BTCUSDT",
        );
        assert!(decode_market_message(&neg_price).is_err());

        let neg_size = test_encode::ob_l50(
            5_000,
            10,
            5_000,
            1,
            2,
            2,
            true,
            &[(10_100, -1)],
            &[],
            "BTCUSDT",
        );
        assert!(decode_market_message(&neg_size).is_err());

        let zero_ts =
            test_encode::ob_l50(0, 10, 0, 1, 2, 2, true, &[(10_100, 100)], &[], "BTCUSDT");
        assert!(decode_market_message(&zero_ts).is_err());
    }

    #[test]
    fn trade_bool_enum_accepts_sbe_null_and_rejects_unknown_values() {
        let mut frame = test_encode::public_trade(
            3_000,
            2,
            2,
            &[TradeSpec {
                fill_time_us: 3_000,
                price: 10_000,
                size: 100,
                seq: 1,
                side: Side::Buy,
                block_trade: None,
                rpi: Some(false),
                exec_id: "t1",
            }],
            "BTCUSDT",
        );
        // Offset of isBlockTrade inside first tradeItem:
        // header(8) + body(10) + group_hdr(4) + 4*i64(32) + side(1) = 55.
        let is_block_offset = HEADER_LEN + PUBLIC_TRADE_MIN_BLOCK_LEN + 4 + 32 + 1;
        frame[is_block_offset] = BOOL_NULL;
        let SbeMessage::Trades(batch) = decode_market_message(&frame).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(batch.trades[0].extra.block_trade, None);

        frame[is_block_offset] = 7;
        assert!(decode_market_message(&frame).is_err());

        // Invalid side (0 = UNKNOWN).
        let mut bad_side = frame;
        bad_side[is_block_offset] = BOOL_FALSE;
        bad_side[is_block_offset - 1] = 0;
        assert!(decode_market_message(&bad_side).is_err());
    }
}
