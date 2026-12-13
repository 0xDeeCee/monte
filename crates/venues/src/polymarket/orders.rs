//! Order state tracker and event decoder for Polymarket CLOB live order entry.
//!
//! Tracks active orders (`InternalOrderId <-> venue_order_id`), deduplicates
//! fills across Polymarket's User WebSocket `trade` lifecycle (`MATCHED` ->
//! `MINED` -> `CONFIRMED`) and REST `GET /data/trades` reconciliation, and
//! converts `POST /order`, `DELETE /order`, `DELETE /cancel-market-orders`,
//! and User WebSocket `order`/`trade` messages into [`VenueEvent`]s.

use super::rest::{
    CancelOrdersResponse, MakerOrderRecord, OpenOrderRecord, PostOrderResponse, TradeRecord,
    classify_cancel_reject, classify_submit_reject, deserialize_null_default,
};
use crate::worker::{VenueEvent, now_timestamp_ns};
use monte_core::{InternalOrderId, OrderType, Side, TimeInForce, Timestamp, VenueOrderId};
use monte_execution::{
    ExecutionError, FillLiquidity, OrderEvent, RejectReason, SubmitOrderRequest,
};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

const QTY_EPS: f64 = 1e-6;

/// Parsed User WebSocket `order` event (`event_type == "order"`).
#[derive(Clone, Debug, Deserialize)]
pub struct WsOrderMessage {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(rename = "type", default, deserialize_with = "deserialize_null_default")]
    pub msg_type: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub original_size: Option<String>,
    #[serde(default)]
    pub size_matched: Option<String>,
    #[serde(default)]
    pub timestamp: Option<Value>,
}

/// Parsed User WebSocket `trade` event (`event_type == "trade"`).
#[derive(Clone, Debug, Deserialize)]
pub struct WsTradeMessage {
    pub id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub market: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub asset_id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub side: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub size: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub price: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default)]
    pub taker_order_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub maker_orders: Vec<MakerOrderRecord>,
    #[serde(default)]
    pub fee_rate_bps: Option<String>,
    #[serde(default)]
    pub trader_side: Option<String>,
    #[serde(default)]
    pub transaction_hash: Option<String>,
    #[serde(default)]
    pub match_time_micro: Option<String>,
    #[serde(default, alias = "match_time")]
    pub matchtime: Option<Value>,
    #[serde(default)]
    pub timestamp: Option<Value>,
}

#[derive(Clone, Debug)]
struct TrackedOrder {
    internal_order_id: InternalOrderId,
    venue_order_id: String,
    side: Side,
    is_ioc: bool,
    quantity: f64,
    filled_quantity: f64,
    expected_trade_ids: HashSet<String>,
    cancel_requested: bool,
    terminal: bool,
}

/// Polymarket CTF Exchange taker fee in quote (USDC) and share units.
///
/// Polymarket's `CTFExchange` fee schedule is symmetric in price:
/// `fee_quote = (fee_rate_bps / 10_000) * min(price, 1 - price) * qty`.
/// For BUY taker fills, Polymarket deducts the fee in outcome shares
/// (`fee_shares = fee_quote / price`), whereas for SELL taker fills the fee is
/// deducted from USDC proceeds (`fee_shares = 0`).
pub(crate) fn polymarket_taker_fee(side: Side, price: f64, qty: f64, fee_rate_bps: f64) -> (f64, f64) {
    if !fee_rate_bps.is_finite() || fee_rate_bps <= 0.0 || !price.is_finite() || price <= 0.0 || price >= 1.0 {
        return (0.0, 0.0);
    }
    let fee_quote = (fee_rate_bps / 10_000.0) * price.min(1.0 - price) * qty;
    let fee_shares = match side {
        Side::Buy => fee_quote / price,
        Side::Sell => 0.0,
    };
    (fee_quote, fee_shares)
}

/// Tracks every order placed in this session and decodes Polymarket REST & WS
/// events into `VenueEvent`s.
pub struct PolymarketOrderTracker {
    token_id: String,
    condition_id: String,
    by_venue_id: HashMap<String, TrackedOrder>,
    venue_id_by_internal: HashMap<InternalOrderId, String>,
    /// Deduplication keys `(trade_id, venue_order_id)` for already-emitted fills.
    seen_fills: HashSet<(String, String)>,
    /// Trade IDs seen before startup or already accounted for.
    ignored_trade_ids: HashSet<String>,
    /// Net position change from our own fills in this session (in outcome shares,
    /// net of BUY share-denominated taker fees, for balance reconciliation).
    session_net_fill_qty: f64,
}

impl PolymarketOrderTracker {
    pub fn new(token_id: String, condition_id: String) -> Self {
        Self {
            token_id,
            condition_id,
            by_venue_id: HashMap::new(),
            venue_id_by_internal: HashMap::new(),
            seen_fills: HashSet::new(),
            ignored_trade_ids: HashSet::new(),
            session_net_fill_qty: 0.0,
        }
    }

    /// Record trade IDs that already existed before this session started so
    /// reconnect reconciliation never mistakes historical fills for unknown fills.
    pub fn seed_existing_trades(&mut self, trades: &[TradeRecord]) {
        for trade in trades {
            self.ignored_trade_ids.insert(trade.id.clone());
        }
    }

    pub fn venue_order_id(&self, internal_id: &InternalOrderId) -> Option<&str> {
        self.venue_id_by_internal.get(internal_id).map(String::as_str)
    }

    pub fn has_open_orders(&self) -> bool {
        self.by_venue_id.values().any(|o| !o.terminal)
    }

    pub fn open_venue_order_ids(&self) -> Vec<String> {
        self.by_venue_id
            .values()
            .filter(|o| !o.terminal)
            .map(|o| o.venue_order_id.clone())
            .collect()
    }

    pub fn session_net_fill_qty(&self) -> f64 {
        self.session_net_fill_qty
    }

    /// Mark an order as having a cancel in flight so its cancellation emits
    /// `CancelAccepted` rather than an unsolicited `Expired`.
    pub fn mark_cancel_requested(&mut self, internal_id: &InternalOrderId) -> Option<String> {
        let venue_id = self.venue_id_by_internal.get(internal_id)?.clone();
        if let Some(order) = self.by_venue_id.get_mut(&venue_id) {
            order.cancel_requested = true;
        }
        Some(venue_id)
    }

    /// Clear `cancel_requested` after a definitive HTTP cancel failure so a
    /// subsequent unsolicited exchange cancellation emits `Expired`.
    pub fn clear_cancel_requested(&mut self, internal_id: &InternalOrderId) {
        if let Some(venue_id) = self.venue_id_by_internal.get(internal_id)
            && let Some(order) = self.by_venue_id.get_mut(venue_id)
        {
            order.cancel_requested = false;
        }
    }

    /// Mark all listed internal orders as having a cancel requested (for `CancelAll`).
    pub fn mark_cancel_all_requested(&mut self, internal_ids: &[InternalOrderId]) {
        for id in internal_ids {
            let _ = self.mark_cancel_requested(id);
        }
        // Also mark any other open orders we know about so cancel-market-orders
        // reports them cleanly as CancelAccepted.
        for order in self.by_venue_id.values_mut() {
            if !order.terminal {
                order.cancel_requested = true;
            }
        }
    }

    /// Clear `cancel_requested` on all non-terminal orders after a failed `CancelAll`.
    pub fn clear_cancel_all_requested(&mut self) {
        for order in self.by_venue_id.values_mut() {
            if !order.terminal {
                order.cancel_requested = false;
            }
        }
    }

    /// Process the synchronous `POST /order` response.
    pub fn on_post_order_response(
        &mut self,
        request: &SubmitOrderRequest,
        resp: PostOrderResponse,
    ) -> Vec<VenueEvent> {
        let now = now_timestamp_ns();
        if !resp.success || resp.order_id.trim().is_empty() {
            let msg = resp
                .error_msg
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("order rejected (status={})", resp.status));
            let reason = classify_submit_reject(None, &msg);
            return vec![VenueEvent::local(OrderEvent::Rejected {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                reason,
                transaction_hash: None,
            })];
        }

        let venue_id = resp.order_id.trim().to_owned();
        let status_lower = resp.status.to_ascii_lowercase();
        let is_ioc = matches!(request.order_type, OrderType::Ioc)
            || matches!(request.time_in_force, TimeInForce::Ioc);
        let expected_trade_ids: HashSet<String> = resp
            .trade_ids
            .into_iter()
            .filter(|id| !id.trim().is_empty())
            .collect();
        let tracked = TrackedOrder {
            internal_order_id: request.internal_order_id.clone(),
            venue_order_id: venue_id.clone(),
            side: request.side,
            is_ioc,
            quantity: request.quantity,
            filled_quantity: 0.0,
            expected_trade_ids,
            cancel_requested: false,
            terminal: false,
        };
        self.venue_id_by_internal
            .insert(request.internal_order_id.clone(), venue_id.clone());
        self.by_venue_id.insert(venue_id.clone(), tracked);

        let mut events = vec![VenueEvent::local(OrderEvent::Accepted {
            timestamp: now,
            internal_order_id: request.internal_order_id.clone(),
            venue_order_id: VenueOrderId::from(venue_id.clone()),
            transaction_hash: resp.transaction_hashes.first().cloned(),
        })];

        // If an IOC/FAK order matched nothing (`unmatched` or immediate `canceled`),
        // it leaves the book immediately.
        if status_lower == "unmatched" || (is_ioc && status_lower == "canceled") {
            if let Some(order) = self.by_venue_id.get_mut(&venue_id) {
                order.terminal = true;
            }
            events.push(VenueEvent::local(OrderEvent::Expired {
                timestamp: now,
                internal_order_id: request.internal_order_id.clone(),
                transaction_hash: None,
            }));
        }

        events
    }

    /// Process a `DELETE /order` response.
    pub fn on_cancel_order_response(
        &mut self,
        internal_id: &InternalOrderId,
        venue_id: &str,
        resp: CancelOrdersResponse,
    ) -> Vec<VenueEvent> {
        let now = now_timestamp_ns();
        if resp.canceled.iter().any(|id| id == venue_id) {
            if let Some(order) = self.by_venue_id.get_mut(venue_id) {
                if order.terminal {
                    return Vec::new();
                }
                order.terminal = true;
            }
            return vec![VenueEvent::local(OrderEvent::CancelAccepted {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                transaction_hash: None,
            })];
        }
        if let Some(reason_msg) = resp.not_canceled.get(venue_id) {
            if let Some(order) = self.by_venue_id.get_mut(venue_id) {
                order.cancel_requested = false;
            }
            let reason = classify_cancel_reject(None, reason_msg);
            return vec![VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            })];
        }
        // Empty canceled + empty not_canceled can happen if the order already left the book.
        if let Some(order) = self.by_venue_id.get_mut(venue_id) {
            if order.terminal {
                return Vec::new();
            }
            order.cancel_requested = false;
        }
        vec![VenueEvent::local(OrderEvent::CancelRejected {
            timestamp: now,
            internal_order_id: internal_id.clone(),
            reason: RejectReason::OrderNotLive("order not returned in cancel response".to_owned()),
            transaction_hash: None,
        })]
    }

    /// Process a `DELETE /cancel-market-orders` response for `WorkerCommand::CancelAll`.
    pub fn on_cancel_all_response(
        &mut self,
        requested: &[InternalOrderId],
        resp: CancelOrdersResponse,
    ) -> Vec<VenueEvent> {
        let now = now_timestamp_ns();
        let canceled_set: HashSet<&str> = resp.canceled.iter().map(String::as_str).collect();
        let mut events = Vec::new();
        let mut emitted: HashSet<InternalOrderId> = HashSet::new();

        for venue_id in &resp.canceled {
            if let Some(order) = self.by_venue_id.get_mut(venue_id)
                && !order.terminal
            {
                order.terminal = true;
                emitted.insert(order.internal_order_id.clone());
                events.push(VenueEvent::local(OrderEvent::CancelAccepted {
                    timestamp: now,
                    internal_order_id: order.internal_order_id.clone(),
                    transaction_hash: None,
                }));
            }
        }

        // Reset cancel_requested on any non-terminal order not confirmed canceled.
        for order in self.by_venue_id.values_mut() {
            if !order.terminal && !canceled_set.contains(order.venue_order_id.as_str()) {
                order.cancel_requested = false;
            }
        }

        for internal_id in requested {
            if emitted.contains(internal_id) {
                continue;
            }
            let Some(venue_id) = self.venue_id_by_internal.get(internal_id).cloned() else {
                events.push(VenueEvent::local(OrderEvent::CancelRejected {
                    timestamp: now,
                    internal_order_id: internal_id.clone(),
                    reason: RejectReason::OrderNotLive("unknown venue order ID".to_owned()),
                    transaction_hash: None,
                }));
                continue;
            };
            if canceled_set.contains(venue_id.as_str()) {
                continue;
            }
            if let Some(order) = self.by_venue_id.get(&venue_id)
                && order.terminal
            {
                continue;
            }
            let reason = resp
                .not_canceled
                .get(&venue_id)
                .map(|msg| classify_cancel_reject(None, msg))
                .unwrap_or_else(|| {
                    RejectReason::OrderNotLive(
                        "order not canceled by cancel-market-orders".to_owned(),
                    )
                });
            events.push(VenueEvent::local(OrderEvent::CancelRejected {
                timestamp: now,
                internal_order_id: internal_id.clone(),
                reason,
                transaction_hash: None,
            }));
        }

        events
    }

    /// Process a User WebSocket `order` event.
    pub fn on_ws_order(&mut self, msg: &WsOrderMessage) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !msg.asset_id.is_empty() && msg.asset_id != self.token_id {
            return Ok(Vec::new());
        }
        let Some(order) = self.by_venue_id.get_mut(&msg.id) else {
            // Order from before startup or another strategy is ignored on placement/cancel
            // if we never placed it, except an active placement in our market that we
            // did not place is fatal.
            if msg.msg_type.eq_ignore_ascii_case("PLACEMENT") {
                return Err(ExecutionError::new(format!(
                    "Polymarket reported order placement {} in {} that this strategy did not place",
                    msg.id, self.token_id
                )));
            }
            return Ok(Vec::new());
        };
        if order.terminal {
            return Ok(Vec::new());
        }
        let venue_ts = parse_ws_timestamp_ns(msg.timestamp.as_ref());
        let event_ts = venue_ts.unwrap_or_else(now_timestamp_ns);
        let msg_type = msg.msg_type.to_ascii_uppercase();
        let status = msg
            .status
            .as_deref()
            .unwrap_or("")
            .to_ascii_uppercase();

        if msg_type == "CANCELLATION" || status == "CANCELED" || status == "CANCELLED" {
            order.terminal = true;
            let ev = if order.cancel_requested {
                OrderEvent::CancelAccepted {
                    timestamp: event_ts,
                    internal_order_id: order.internal_order_id.clone(),
                    transaction_hash: None,
                }
            } else {
                OrderEvent::Expired {
                    timestamp: event_ts,
                    internal_order_id: order.internal_order_id.clone(),
                    transaction_hash: None,
                }
            };
            return Ok(vec![wrap_event(ev, venue_ts)]);
        }

        Ok(Vec::new())
    }

    /// Process a User WebSocket `trade` event.
    pub fn on_ws_trade(&mut self, msg: &WsTradeMessage) -> Result<Vec<VenueEvent>, ExecutionError> {
        if !msg.market.is_empty()
            && !msg.market.eq_ignore_ascii_case(&self.condition_id)
            && !msg.asset_id.is_empty()
            && msg.asset_id != self.token_id
        {
            return Ok(Vec::new());
        }
        let status = msg.status.to_ascii_uppercase();
        if status == "FAILED" {
            // Check whether we already emitted a fill for this trade.
            let was_ours = self
                .seen_fills
                .iter()
                .any(|(tid, _)| tid == &msg.id);
            if was_ours {
                return Err(ExecutionError::new(format!(
                    "Polymarket trade {} failed on-chain settlement after MATCHED",
                    msg.id
                )));
            }
            return Ok(Vec::new());
        }
        // Only apply fills on MATCHED / MINED / CONFIRMED (deduplicated by seen_fills).
        if !matches!(status.as_str(), "MATCHED" | "MINED" | "CONFIRMED") {
            return Ok(Vec::new());
        }
        let venue_ts = parse_trade_timestamp_ns(
            msg.match_time_micro.as_deref(),
            msg.matchtime.as_ref(),
            msg.timestamp.as_ref(),
        );
        self.apply_trade(
            &msg.id,
            &msg.asset_id,
            &msg.side,
            &msg.price,
            &msg.size,
            msg.taker_order_id.as_deref(),
            &msg.maker_orders,
            msg.fee_rate_bps.as_deref(),
            msg.trader_side.as_deref(),
            msg.transaction_hash.as_deref(),
            venue_ts,
        )
    }

    /// Reconcile a REST `TradeRecord` after a WebSocket disconnect.
    pub fn reconcile_trade(
        &mut self,
        trade: &TradeRecord,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        if self.ignored_trade_ids.contains(&trade.id) {
            return Ok(Vec::new());
        }
        let status = trade.status.to_ascii_uppercase();
        if status == "FAILED" {
            if self.seen_fills.iter().any(|(tid, _)| tid == &trade.id) {
                return Err(ExecutionError::new(format!(
                    "Polymarket trade {} failed on-chain settlement during reconnect reconciliation",
                    trade.id
                )));
            }
            return Ok(Vec::new());
        }
        if !matches!(status.as_str(), "MATCHED" | "MINED" | "CONFIRMED") {
            return Ok(Vec::new());
        }
        let venue_ts = parse_trade_timestamp_ns(
            trade.match_time_micro.as_deref(),
            trade.match_time.as_ref(),
            trade.last_update.as_ref(),
        );
        self.apply_trade(
            &trade.id,
            &trade.asset_id,
            &trade.side,
            &trade.price,
            &trade.size,
            Some(&trade.taker_order_id),
            &trade.maker_orders,
            trade.fee_rate_bps.as_deref(),
            trade.trader_side.as_deref(),
            trade.transaction_hash.as_deref(),
            venue_ts,
        )
    }

    /// Reconcile one tracked open order against `GET /data/order/{id}` after a disconnect.
    pub fn reconcile_order_status(
        &mut self,
        venue_id: &str,
        record: Option<&OpenOrderRecord>,
    ) -> Vec<VenueEvent> {
        let Some(order) = self.by_venue_id.get_mut(venue_id) else {
            return Vec::new();
        };
        if order.terminal {
            return Vec::new();
        }
        let now = now_timestamp_ns();
        let status = record
            .map(|r| r.status.to_ascii_uppercase())
            .unwrap_or_else(|| "CANCELED".to_owned());
        match status.as_str() {
            "LIVE" | "OPEN" | "DELAYED" => Vec::new(),
            "MATCHED" => {
                // Only mark terminal when our recorded fills account for the full
                // order quantity; otherwise leave open so the recovery settle loop
                // continues polling `GET /data/trades` until the fill arrives.
                if order.filled_quantity + QTY_EPS >= order.quantity {
                    order.terminal = true;
                }
                Vec::new()
            }
            // CANCELED / CANCELLED / UNMATCHED and any other terminal status
            _ => {
                // If REST shows matched shares not yet reflected in our fills, leave
                // the order open so the recovery settle loop keeps polling trades.
                if let Some(matched) = record
                    .and_then(|r| r.size_matched.trim().parse::<f64>().ok())
                    .filter(|v| v.is_finite())
                    && matched > order.filled_quantity + QTY_EPS
                {
                    return Vec::new();
                }
                order.terminal = true;
                let ev = if order.cancel_requested {
                    OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: order.internal_order_id.clone(),
                        transaction_hash: None,
                    }
                } else {
                    OrderEvent::Expired {
                        timestamp: now,
                        internal_order_id: order.internal_order_id.clone(),
                        transaction_hash: None,
                    }
                };
                vec![VenueEvent::local(ev)]
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_trade(
        &mut self,
        trade_id: &str,
        asset_id: &str,
        _side_str: &str,
        price_str: &str,
        size_str: &str,
        taker_order_id: Option<&str>,
        maker_orders: &[MakerOrderRecord],
        fee_rate_bps_str: Option<&str>,
        trader_side: Option<&str>,
        tx_hash: Option<&str>,
        venue_ts: Option<Timestamp>,
    ) -> Result<Vec<VenueEvent>, ExecutionError> {
        let event_ts = venue_ts.unwrap_or_else(now_timestamp_ns);
        let tx = tx_hash
            .filter(|h| !h.trim().is_empty() && !h.chars().all(|c| c == '0' || c == 'x'))
            .map(str::to_owned);
        let fee_rate_bps: f64 = fee_rate_bps_str
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .unwrap_or(0.0);
        let mut events = Vec::new();
        let mut matched_any = false;

        // 1. Check if we are the taker on this trade.
        if let Some(taker_id) = taker_order_id
            && !taker_id.is_empty()
            && let Some(taker_side) = self.by_venue_id.get(taker_id).map(|o| o.side)
        {
            matched_any = true;
            let key = (trade_id.to_owned(), taker_id.to_owned());
            if !self.seen_fills.contains(&key) {
                let price: f64 = price_str.parse().unwrap_or(0.0);
                let qty: f64 = size_str.parse().unwrap_or(0.0);
                if price.is_finite() && price > 0.0 && qty.is_finite() && qty > 0.0 {
                    self.seen_fills.insert(key);
                    let (fee_quote, fee_shares) =
                        polymarket_taker_fee(taker_side, price, qty, fee_rate_bps);
                    if let Some(ev) = self.record_fill(
                        taker_id,
                        trade_id,
                        format!("{trade_id}:taker"),
                        FillLiquidity::Aggressive,
                        price,
                        qty,
                        fee_quote,
                        fee_shares,
                        tx.clone(),
                        event_ts,
                        venue_ts,
                    ) {
                        events.push(ev);
                    }
                }
            }
        }

        // 2. Check if any of our maker orders were filled in this trade.
        for (idx, maker) in maker_orders.iter().enumerate() {
            if !maker.asset_id.is_empty() && maker.asset_id != self.token_id {
                continue;
            }
            if self.by_venue_id.contains_key(&maker.order_id) {
                matched_any = true;
                let key = (trade_id.to_owned(), maker.order_id.clone());
                if !self.seen_fills.contains(&key) {
                    let price_src = if maker.price.trim().is_empty() {
                        price_str
                    } else {
                        &maker.price
                    };
                    let price: f64 = price_src.parse().unwrap_or(0.0);
                    let qty: f64 = maker.matched_amount.parse().unwrap_or(0.0);
                    if price.is_finite() && price > 0.0 && qty.is_finite() && qty > 0.0 {
                        self.seen_fills.insert(key);
                        // Polymarket makers pay 0 execution fee (rebates are paid out-of-band).
                        if let Some(ev) = self.record_fill(
                            &maker.order_id,
                            trade_id,
                            format!("{trade_id}:maker:{idx}"),
                            FillLiquidity::Passive,
                            price,
                            qty,
                            0.0,
                            0.0,
                            tx.clone(),
                            event_ts,
                            venue_ts,
                        ) {
                            events.push(ev);
                        }
                    }
                }
            }
        }

        // 3. A fill on our token_id that does not match any order this strategy placed is fatal!
        if !matched_any
            && asset_id == self.token_id
            && !self.ignored_trade_ids.contains(trade_id)
            && !matches!(trader_side, Some(s) if s.is_empty())
        {
            return Err(ExecutionError::new(format!(
                "Polymarket reported fill {trade_id} on token {} for an order this strategy did not place",
                self.token_id
            )));
        }

        Ok(events)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_fill(
        &mut self,
        venue_id: &str,
        trade_id: &str,
        fill_id: String,
        liquidity: FillLiquidity,
        price: f64,
        quantity: f64,
        fee_quote: f64,
        fee_shares: f64,
        transaction_hash: Option<String>,
        event_ts: Timestamp,
        venue_ts: Option<Timestamp>,
    ) -> Option<VenueEvent> {
        let order = self.by_venue_id.get_mut(venue_id)?;
        order.filled_quantity += quantity;
        order.expected_trade_ids.remove(trade_id);
        let signed = match order.side {
            Side::Buy => quantity - fee_shares,
            Side::Sell => -quantity,
        };
        self.session_net_fill_qty += signed;
        let left_book = order.filled_quantity + QTY_EPS >= order.quantity
            || (order.is_ioc && order.expected_trade_ids.is_empty());
        if left_book {
            order.terminal = true;
        }
        let ev = OrderEvent::Filled {
            timestamp: event_ts,
            internal_order_id: order.internal_order_id.clone(),
            fill_id,
            liquidity,
            side: order.side,
            price,
            quantity,
            fee_quote,
            transaction_hash,
            left_book,
        };
        Some(wrap_event(ev, venue_ts))
    }
}

fn wrap_event(event: OrderEvent, venue_ts: Option<Timestamp>) -> VenueEvent {
    match venue_ts {
        Some(_) => VenueEvent::venue(event),
        None => VenueEvent::local(event),
    }
}

fn parse_numeric_value(val: &Value) -> Option<u64> {
    if let Some(u) = val.as_u64() {
        Some(u)
    } else if let Some(s) = val.as_str() {
        s.trim().parse::<u64>().ok()
    } else {
        None
    }
}

/// Parse Polymarket timestamp (seconds, milliseconds, or microseconds) to nanoseconds.
pub fn parse_ws_timestamp_ns(val: Option<&Value>) -> Option<Timestamp> {
    let raw = parse_numeric_value(val?)?;
    if raw == 0 {
        return None;
    }
    if raw < 100_000_000_000 {
        raw.checked_mul(1_000_000_000)
    } else if raw < 100_000_000_000_000 {
        raw.checked_mul(1_000_000)
    } else if raw < 100_000_000_000_000_000 {
        raw.checked_mul(1_000)
    } else {
        Some(raw)
    }
}

/// Prefer `match_time_micro` (Unix microseconds), falling back to `matchtime` / `timestamp`.
pub fn parse_trade_timestamp_ns(
    match_time_micro: Option<&str>,
    matchtime: Option<&Value>,
    timestamp: Option<&Value>,
) -> Option<Timestamp> {
    if let Some(micro_str) = match_time_micro
        && let Ok(us) = micro_str.trim().parse::<u64>()
        && us > 0
    {
        return us.checked_mul(1_000);
    }
    parse_ws_timestamp_ns(matchtime).or_else(|| parse_ws_timestamp_ns(timestamp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::{ActorId, InstrumentId};

    const TOK: &str = "123456";
    const COND: &str = "0xcond";

    fn submit_req(
        id: &str,
        side: Side,
        order_type: OrderType,
        tif: TimeInForce,
        qty: f64,
    ) -> SubmitOrderRequest {
        SubmitOrderRequest {
            internal_order_id: InternalOrderId::new(id),
            actor_id: ActorId::new("a1"),
            instrument: InstrumentId::new("POLYMARKET.TEST_YES_00000000"),
            side,
            price: 0.80,
            quantity: qty,
            order_type,
            time_in_force: tif,
            post_only: false,
            timestamp: 1_000,
            reference_price: None,
        }
    }

    #[test]
    fn taker_fee_uses_symmetric_curve_and_buy_deducts_fee_shares() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let buy_req = submit_req("b1", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker.on_post_order_response(
            &buy_req,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xbuy".to_owned(),
                status: "matched".to_owned(),
                making_amount: "8".to_owned(),
                taking_amount: "10".to_owned(),
                transaction_hashes: vec![],
                trade_ids: vec!["t-buy".to_owned()],
            },
        );
        // At price 0.80, min(p, 1-p) = 0.20; 1000 bps -> fee_quote = 0.10 * 0.20 * 10 = 0.20 USDC;
        // BUY fee_shares = 0.20 / 0.80 = 0.25 shares -> net share delta = 9.75.
        let evs = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-buy".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "10".to_owned(),
                price: "0.80".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xbuy".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: Some("1000".to_owned()),
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert_eq!(evs.len(), 1);
        match &evs[0].event {
            OrderEvent::Filled {
                liquidity,
                fee_quote,
                left_book,
                ..
            } => {
                assert_eq!(*liquidity, FillLiquidity::Aggressive);
                assert!((*fee_quote - 0.20).abs() < 1e-9);
                assert!(*left_book);
            }
            other => panic!("expected Filled, got {other:?}"),
        }
        assert!((tracker.session_net_fill_qty() - 9.75).abs() < 1e-9);

        // SELL taker at 0.80 pays fee in USDC (fee_shares = 0) -> net share delta -= 10.0.
        let sell_req = submit_req("s1", Side::Sell, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker.on_post_order_response(
            &sell_req,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xsell".to_owned(),
                status: "matched".to_owned(),
                making_amount: "10".to_owned(),
                taking_amount: "8".to_owned(),
                transaction_hashes: vec![],
                trade_ids: vec!["t-sell".to_owned()],
            },
        );
        let evs2 = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-sell".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "SELL".to_owned(),
                size: "10".to_owned(),
                price: "0.80".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xsell".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: Some("1000".to_owned()),
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert_eq!(evs2.len(), 1);
        assert!((tracker.session_net_fill_qty() - (-0.25)).abs() < 1e-9);
    }

    #[test]
    fn limit_ioc_and_multi_trade_fak_sweep_handle_left_book_and_unmatched() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        // (Limit, Ioc) returning status "canceled" emits Accepted + Expired.
        let req1 = submit_req("ioc-1", Side::Buy, OrderType::Limit, TimeInForce::Ioc, 10.0);
        let evs1 = tracker.on_post_order_response(
            &req1,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0x1".to_owned(),
                status: "canceled".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec![],
            },
        );
        assert_eq!(evs1.len(), 2);
        assert!(matches!(evs1[0].event, OrderEvent::Accepted { .. }));
        assert!(matches!(evs1[1].event, OrderEvent::Expired { .. }));
        assert!(!tracker.has_open_orders());

        // Multi-trade FAK sweep keeps left_book = false until the last expected trade arrives.
        let req2 = submit_req("fak-2", Side::Buy, OrderType::Ioc, TimeInForce::Ioc, 10.0);
        tracker.on_post_order_response(
            &req2,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0x2".to_owned(),
                status: "matched".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec!["t1".to_owned(), "t2".to_owned()],
            },
        );
        let f1 = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t1".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "4".to_owned(),
                price: "0.50".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0x2".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(f1[0].event, OrderEvent::Filled { left_book: false, .. }));
        assert!(tracker.has_open_orders());

        let f2 = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t2".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "4".to_owned(),
                price: "0.51".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0x2".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(f2[0].event, OrderEvent::Filled { left_book: true, .. }));
        assert!(!tracker.has_open_orders());
    }

    #[test]
    fn failed_settlement_unknown_placement_and_unknown_fill_are_fatal() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        // Unknown PLACEMENT in our token is fatal.
        let err = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xstranger".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "PLACEMENT".to_owned(),
                status: Some("LIVE".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap_err();
        assert!(err.to_string().contains("did not place"));

        // Unknown fill in our token is fatal.
        let err2 = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-unknown".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "5".to_owned(),
                price: "0.50".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xstranger".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap_err();
        assert!(err2.to_string().contains("did not place"));

        // FAILED settlement after MATCHED fill is fatal.
        let req = submit_req("g1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker.on_post_order_response(
            &req,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xg1".to_owned(),
                status: "live".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec![],
            },
        );
        let _ = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-fail".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "5".to_owned(),
                price: "0.50".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xg1".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        let err3 = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-fail".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "5".to_owned(),
                price: "0.50".to_owned(),
                status: "FAILED".to_owned(),
                taker_order_id: Some("0xg1".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap_err();
        assert!(err3.to_string().contains("failed on-chain settlement"));
    }

    #[test]
    fn seen_fills_not_poisoned_by_empty_fill_and_cancel_all_resets_cancel_requested() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let req = submit_req("o1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker.on_post_order_response(
            &req,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xo1".to_owned(),
                status: "live".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec![],
            },
        );
        // Malformed/zero-size trade does not poison seen_fills.
        let empty = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-retry".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "".to_owned(),
                price: "0.50".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xo1".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert!(empty.is_empty());

        // Reconcile status MATCHED before fill arrives leaves order open.
        let rec = OpenOrderRecord {
            id: "0xo1".to_owned(),
            status: "MATCHED".to_owned(),
            market: COND.to_owned(),
            asset_id: TOK.to_owned(),
            side: "BUY".to_owned(),
            original_size: "5".to_owned(),
            size_matched: "5".to_owned(),
            price: "0.50".to_owned(),
            created_at: None,
        };
        assert!(tracker.reconcile_order_status("0xo1", Some(&rec)).is_empty());
        assert!(tracker.has_open_orders());

        // Subsequent valid trade still applies.
        let applied = tracker
            .on_ws_trade(&WsTradeMessage {
                id: "t-retry".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                size: "5".to_owned(),
                price: "0.50".to_owned(),
                status: "MATCHED".to_owned(),
                taker_order_id: Some("0xo1".to_owned()),
                maker_orders: vec![],
                fee_rate_bps: None,
                trader_side: Some("TAKER".to_owned()),
                transaction_hash: None,
                match_time_micro: None,
                matchtime: None,
                timestamp: None,
            })
            .unwrap();
        assert_eq!(applied.len(), 1);
        assert!(!tracker.has_open_orders());

        // Partial cancel-all resets cancel_requested so later unsolicited cancel emits Expired.
        let req2 = submit_req("o2", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker.on_post_order_response(
            &req2,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xo2".to_owned(),
                status: "live".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec![],
            },
        );
        tracker.mark_cancel_all_requested(&[InternalOrderId::new("o2")]);
        let mut not_canceled = HashMap::new();
        not_canceled.insert("0xo2".to_owned(), "temporary error".to_owned());
        let rej = tracker.on_cancel_all_response(
            &[InternalOrderId::new("o2")],
            CancelOrdersResponse {
                canceled: vec![],
                not_canceled,
            },
        );
        assert!(matches!(rej[0].event, OrderEvent::CancelRejected { .. }));
        let exp = tracker
            .on_ws_order(&WsOrderMessage {
                id: "0xo2".to_owned(),
                market: COND.to_owned(),
                asset_id: TOK.to_owned(),
                side: "BUY".to_owned(),
                price: "0.50".to_owned(),
                msg_type: "CANCELLATION".to_owned(),
                status: Some("CANCELED".to_owned()),
                original_size: None,
                size_matched: None,
                timestamp: None,
            })
            .unwrap();
        assert!(matches!(exp[0].event, OrderEvent::Expired { .. }));
    }

    #[test]
    fn mint_merge_maker_fill_on_complementary_taker_token_reconciles() {
        let mut tracker = PolymarketOrderTracker::new(TOK.to_owned(), COND.to_owned());
        let req = submit_req("mm-1", Side::Buy, OrderType::Limit, TimeInForce::Gtc, 5.0);
        tracker.on_post_order_response(
            &req,
            PostOrderResponse {
                success: true,
                error_msg: None,
                order_id: "0xmm1".to_owned(),
                status: "live".to_owned(),
                making_amount: String::new(),
                taking_amount: String::new(),
                transaction_hashes: vec![],
                trade_ids: vec![],
            },
        );
        // Mint/Merge trade: taker was on complementary outcome token ("999999"),
        // while our resting maker order on TOK ("123456") was filled.
        let trade = TradeRecord {
            id: "t-mint-merge".to_owned(),
            taker_order_id: "0xother".to_owned(),
            market: COND.to_owned(),
            asset_id: "999999".to_owned(),
            side: "BUY".to_owned(),
            size: "5".to_owned(),
            price: "0.20".to_owned(),
            fee_rate_bps: None,
            status: "CONFIRMED".to_owned(),
            match_time: None,
            match_time_micro: None,
            last_update: None,
            trader_side: Some("MAKER".to_owned()),
            transaction_hash: None,
            maker_orders: vec![MakerOrderRecord {
                order_id: "0xmm1".to_owned(),
                asset_id: TOK.to_owned(),
                matched_amount: "5".to_owned(),
                price: "0.80".to_owned(),
                fee_rate_bps: None,
                side: Some("BUY".to_owned()),
                owner: None,
            }],
        };
        let evs = tracker.reconcile_trade(&trade).unwrap();
        assert_eq!(evs.len(), 1);
        assert!(matches!(
            evs[0].event,
            OrderEvent::Filled {
                liquidity: FillLiquidity::Passive,
                price,
                quantity,
                left_book: true,
                ..
            } if (price - 0.80).abs() < 1e-9 && (quantity - 5.0).abs() < 1e-9
        ));
        assert!(!tracker.has_open_orders());
        assert!((tracker.session_net_fill_qty() - 5.0).abs() < 1e-9);
    }
}
