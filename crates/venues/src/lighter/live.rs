//! Lighter order entry for one perp, on a worker thread.
//!
//! Startup checks that the configured instrument and tick fit the market's
//! definition, that the venue holds this API key's public key, reads the
//! key's transaction nonce, cancels the orders the account already rests on
//! the market (see [`crate::resting_at_startup`]), reads the account's
//! position, and reads recent trades to seed `seen_trades`. It then opens the
//! websocket and subscribes to the account's orders on the market
//! (`account_orders`), its trades (`account_all_trades`), and its
//! transactions' outcomes (`account_tx`).
//!
//! From then on, the worker signs the strategy's requests into batches (see
//! [`super::orders`]) and sends them over the WebSocket (`jsonapi/sendtx`,
//! `jsonapi/sendtxbatch`), pipelining up to [`super::orders::MAX_IN_FLIGHT_TXS`]
//! transactions in flight without waiting for earlier replies, so nonces reach
//! the venue in order without queueing behind HTTP round trips. Nothing else
//! paces requests: one over the account's rate limit comes back as a
//! rejection like any other.
//!
//! Every transaction waits out the account tier's speed bump before it
//! executes: on a Premium account none for a cancel or a post-only order and
//! 140 ms for an order that takes; on a Standard account 300 ms for a cancel
//! or an order that takes, none for a post-only order; and the API key's transactions run in
//! nonce order, so a post-only order sent after a cancel waits for it.
//!
//! Auth tokens for the private channels last 7 hours, so every 6 hours the
//! worker opens a second, freshly subscribed connection and drops the first:
//! messages on both meanwhile are applied once (trades by ID, updates
//! idempotently).
//!
//! A lost or silent connection, or a batch whose reply never came, is
//! recovered (see [`recovery`]). Anything the order state cannot account for
//! is fatal, and so is a recovery that fails. On a fatal, and when the
//! strategy drops the venue with orders open, the worker cancels every order
//! on the market, so nothing is left resting while the strategy shuts down.

mod recovery;
mod rest;

use super::orders::{CancelAction, LighterOrders, SendReply, SendReplyView};
use super::signing::LighterSigner;
use super::tx::{TxContext, auth_token};
use super::units::MarketUnits;
use super::{MarketDefinition, MarketKind};
pub(crate) use crate::live_session::RecoveryLimits;
use crate::live_session::{
    SessionEnd, Socket, connect, disconnected, next_json, read_frame, send_json, send_text,
    spawn_session, within,
};
use crate::resting_at_startup::{RestingAtStartup, RestingOrders, cancel_resting_at_startup};
use crate::worker::{
    COMMAND_CAPACITY, UntimedRequests, WorkerCommand, WorkerOutput, WorkerVenue, now_timestamp_ns,
};
use monte_core::InstrumentId;
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use futures_util::{SinkExt, StreamExt};
pub(crate) use rest::Rest;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

const VENUE: &str = "Lighter";

/// Bounds each step of the handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// How long startup may take in all before the venue gives up.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(90);
/// The venue closes a connection it has heard nothing on for 2 minutes; ping
/// well inside that. Websocket pings do not count against message limits.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// No frame at all for this long, pongs included, means the connection is
/// dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(60);
/// Bounds waiting for a WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch`
/// reply before recovering the connection.
const SEND_REPLY_TIMEOUT: Duration = Duration::from_secs(10);
/// An auth token's life, in seconds; the venue takes up to 8 hours.
const AUTH_LIFETIME_S: i64 = 7 * 60 * 60;
/// How often the connection is replaced, to renew its subscriptions' auth.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(6 * 60 * 60);
/// A read's auth token is renewed once this old.
const AUTH_REUSE: Duration = Duration::from_secs(60 * 60);
/// How long shutdown waits for in-flight WS send replies and a final flush of
/// queued cancels before falling back to `cancel_everything`.
const SHUTDOWN_SEND_GRACE: Duration = Duration::from_secs(5);

/// Everything the venue needs to trade one Lighter perp.
#[derive(Clone)]
pub struct LighterLiveConfig {
    pub instrument: InstrumentId,
    /// The market, as `orderBooks` describes it (see
    /// [`super::fetch_definitions`]).
    pub definition: MarketDefinition,
    pub tick_size: f64,
    /// The REST root, e.g. `https://mainnet.zklighter.elliot.ai`.
    pub rest_url: String,
    pub websocket_url: String,
    /// 304 on mainnet, 300 on testnet.
    pub chain_id: u32,
    /// The API key's private key, 40 bytes of hex.
    pub api_private_key_hex: String,
    pub account_index: i64,
    pub api_key_index: u8,
}

/// Check the account, open the session, and start the venue. Sends no order.
pub fn connect_lighter_live_venue(
    config: LighterLiveConfig,
) -> Result<WorkerVenue, ExecutionError> {
    let signer = LighterSigner::new(&config.api_private_key_hex).map_err(ExecutionError::new)?;
    spawn_live_venue_with(config, signer, RecoveryLimits::default())
}

/// Start the worker and wait for its session to open.
pub(crate) fn spawn_live_venue_with(
    config: LighterLiveConfig,
    signer: LighterSigner,
    limits: RecoveryLimits,
) -> Result<WorkerVenue, ExecutionError> {
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    spawn_session(
        VENUE,
        "lighter-oe",
        commands,
        STARTUP_TIMEOUT,
        move |runtime, output| {
            start(runtime, config, signer, limits, command_rx, output).map(Session::run)
        },
    )
}

/// The market's units, after checking that `config` names it as the venue
/// does and its tick fits.
fn market_units(config: &LighterLiveConfig) -> Result<MarketUnits, String> {
    let definition = &config.definition;
    if definition.kind != MarketKind::Perp {
        return Err(format!(
            "Lighter market {} is not a perp; order entry trades only perps",
            definition.market_index
        ));
    }
    if definition.instrument != config.instrument.as_str() {
        return Err(format!(
            "Lighter names market {} {}, not {}",
            definition.market_index, definition.instrument, config.instrument
        ));
    }
    let units = MarketUnits::new(definition)?;
    units.check_tick_size(config.tick_size)?;
    Ok(units)
}

/// Everything before the session trades. See the module docs.
fn start(
    runtime: &tokio::runtime::Runtime,
    config: LighterLiveConfig,
    signer: LighterSigner,
    limits: RecoveryLimits,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
) -> Result<Session, String> {
    let units = market_units(&config)?;
    let rest = Rest::new(&config.rest_url, config.account_index, config.api_key_index)?;
    let context = TxContext {
        chain_id: config.chain_id,
        account_index: config.account_index,
        api_key_index: config.api_key_index,
    };
    let public_key = signer.public_key_hex();
    let mut orders = LighterOrders::new(
        config.instrument.clone(),
        units,
        signer,
        context,
        now_timestamp_ns(),
    );
    runtime.block_on(async {
        let registered = rest.api_key_public().await?;
        if registered != public_key {
            return Err(format!(
                "Lighter account {} holds another public key for API key {} than this \
                 private key's",
                config.account_index, config.api_key_index
            ));
        }
        orders.set_next_nonce(rest.next_nonce().await?);
        Ok::<(), String>(())
    })?;
    eprintln!(
        "Lighter: trading {} (market {}) for account {} with API key {}",
        config.instrument,
        config.definition.market_index,
        config.account_index,
        config.api_key_index
    );
    let mut auth = AuthCache::default();
    cancel_resting_at_startup(
        &mut RestingLighterOrders {
            runtime,
            rest: &rest,
            orders: &mut orders,
            auth: &mut auth,
        },
        VENUE,
    )
    .map_err(|error| error.message().to_owned())?;
    let socket = runtime.block_on(async {
        // Nothing rests yet, so nothing can move the position before the
        // session opens.
        let account = rest.account().await?;
        let position = orders.account_position(&account)?;
        orders.set_position(position);
        eprintln!("Lighter: position {}", orders.position_text(position));
        let token = auth.fresh(&mut orders)?;
        let startup_ms = now_timestamp_ns() / 1_000_000;
        let prior_trades = rest
            .trades_since(
                orders.units().market_index,
                startup_ms.saturating_sub(recovery::TRADE_LOOKBACK_MS),
                &token,
            )
            .await?;
        orders.seed_seen_trades(&prior_trades);
        open_session(
            &config.websocket_url,
            &rest,
            orders.units().market_index,
            &token,
        )
        .await
    })?;
    while orders.signer().precompute_one()? {}
    Ok(Session {
        websocket_url: config.websocket_url,
        rest,
        limits,
        orders,
        socket,
        commands,
        output,
        auth,
        untimed: UntimedRequests::default(),
        last_frame: Instant::now(),
        opened: Instant::now(),
    })
}

/// An auth token, reused for reads until it is an hour old.
#[derive(Default)]
struct AuthCache {
    token: Option<(String, Instant)>,
}

impl AuthCache {
    /// A token for reads: the cached one while recent.
    fn get(&mut self, orders: &mut LighterOrders) -> Result<String, String> {
        match &self.token {
            Some((token, made)) if made.elapsed() < AUTH_REUSE => Ok(token.clone()),
            _ => self.fresh(orders),
        }
    }

    /// A new token, good for [`AUTH_LIFETIME_S`].
    fn fresh(&mut self, orders: &mut LighterOrders) -> Result<String, String> {
        let deadline = (now_timestamp_ns() / 1_000_000_000) as i64 + AUTH_LIFETIME_S;
        let context = *orders.context();
        let token = auth_token(&context, orders.signer(), deadline)?;
        self.token = Some((token.clone(), Instant::now()));
        Ok(token)
    }
}

struct Session {
    websocket_url: String,
    rest: Rest,
    limits: RecoveryLimits,
    orders: LighterOrders,
    socket: Socket,
    commands: mpsc::Receiver<WorkerCommand>,
    output: WorkerOutput,
    auth: AuthCache,
    /// Requests taken but not yet timed: timed when their batch goes out,
    /// or as soon as nothing will be sent for them.
    untimed: UntimedRequests,
    last_frame: Instant,
    /// When the current connection was opened.
    opened: Instant,
}

impl Session {
    async fn run(mut self) {
        let mut end = self.trade().await;
        while let SessionEnd::Disconnected(reason) = end {
            end = match self.recover(reason).await {
                Ok(()) => self.trade().await,
                Err(end) => end,
            };
        }
        match end {
            SessionEnd::Disconnected(_) => unreachable!("recovered above"),
            SessionEnd::Shutdown => {
                // Graceful shutdown cancels each order; this catches any left.
                if self.orders.has_open_orders() {
                    self.cancel_everything().await;
                }
                let _ = self.socket.close(None).await;
            }
            SessionEnd::Fatal { error, .. } => {
                eprintln!("Lighter venue stopping: {error}");
                self.output.stop(error);
                self.untimed.drain(&self.output);
                self.cancel_everything().await;
                // Requests already queued are dropped; the venue refuses more.
                crate::live_session::drain_commands_after_fatal(&mut self.commands, &self.output)
                    .await;
            }
        }
    }

    async fn trade(&mut self) -> SessionEnd {
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        let mut sent_at: VecDeque<(String, Instant)> = VecDeque::new();
        loop {
            if let Err(end) = self.flush(&mut sent_at).await {
                return end;
            }
            let orders = &self.orders;
            self.untimed
                .settle(&self.output, |internal_order_id| orders.is_queued(internal_order_id));
            let next_deadline = sent_at.front().map(|(_, at)| *at + SEND_REPLY_TIMEOUT);
            let needs_precompute = self.orders.signer().needs_precompute();
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    Some(command) => {
                        self.on_command(command);
                        // Take whatever else is already queued, so requests
                        // the strategy sent together go out as one batch.
                        while let Ok(command) = self.commands.try_recv() {
                            self.on_command(command);
                        }
                    }
                    None => {
                        self.drain_on_shutdown(&mut sent_at).await;
                        return SessionEnd::Shutdown;
                    }
                },
                frame = self.socket.next() => {
                    if let Err(end) = self.on_frame(frame, &mut sent_at).await {
                        return end;
                    }
                }
                _ = async {
                    match next_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    return disconnected("Lighter send reply timed out".to_owned());
                }
                _ = heartbeat.tick() => {
                    if self.last_frame.elapsed() > SILENCE_LIMIT {
                        return disconnected(format!(
                            "Lighter sent nothing for {}s",
                            SILENCE_LIMIT.as_secs()
                        ));
                    }
                    if let Err(error) = self.socket.send(Message::Ping(Vec::new().into())).await {
                        return disconnected(format!("Lighter ping failed: {error}"));
                    }
                    if self.opened.elapsed() >= CONNECTION_LIFETIME
                        && !self.orders.has_in_flight()
                        && let Err(end) = self.renew_connection().await
                    {
                        return end;
                    }
                }
                _ = tokio::task::yield_now(), if needs_precompute => {
                    if let Err(error) = self.orders.signer().precompute_one() {
                        return SessionEnd::Fatal {
                            error: ExecutionError::new(error),
                            connected: true,
                        };
                    }
                }
            }
        }
    }

    /// Flush any queued shutdown cancels over WebSocket and wait briefly
    /// (bounded by `SHUTDOWN_SEND_GRACE`) for in-flight send replies before
    /// returning to `run()`, so an in-flight placement cannot race
    /// `cancel_everything`'s nonce and queued shutdown cancels are not dropped.
    async fn drain_on_shutdown(&mut self, sent_at: &mut VecDeque<(String, Instant)>) {
        if let Err(error) = self.flush(sent_at).await {
            eprintln!("Lighter shutdown flush failed: {error:?}");
        }
        let deadline = Instant::now() + SHUTDOWN_SEND_GRACE;
        while self.orders.has_in_flight() {
            match tokio::time::timeout_at(deadline, self.socket.next()).await {
                Ok(frame) => {
                    if self.on_frame(frame, sent_at).await.is_err() {
                        break;
                    }
                    if let Err(error) = self.flush(sent_at).await {
                        eprintln!("Lighter shutdown flush failed: {error:?}");
                    }
                }
                Err(_) => break,
            }
        }
        self.untimed.drain(&self.output);
    }

    fn on_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        self.untimed.take(&command);
        match &command {
            WorkerCommand::Submit(request) => {
                if let Err(reason) = self.orders.submit(request, now) {
                    self.output.emit_all(command.rejected(now, reason));
                }
            }
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {}
                CancelAction::CancelledLocally => {
                    self.output.emit(OrderEvent::CancelAccepted {
                        timestamp: now,
                        internal_order_id: request.internal_order_id.clone(),
                        transaction_hash: None,
                    });
                }
                CancelAction::Refused(reason) => {
                    self.output.emit_all(command.rejected(now, reason));
                }
            },
            // The capability table gives Lighter no modify, so the order
            // manager never sends one.
            WorkerCommand::Replace(_) => self.output.emit_all(command.rejected(
                now,
                RejectReason::InvalidOrder("Lighter order entry does not modify orders".to_owned()),
            )),
            // One `CancelAllOrders` for the market for already-sent orders;
            // unsent orders are cancelled locally and Lighter reports each
            // resting order it removes.
            WorkerCommand::CancelAll(cancels) => {
                let events = self.orders.cancel_all(cancels, now);
                if !events.is_empty() {
                    self.output.emit_all(events);
                }
            }
        }
    }

    async fn on_frame(
        &mut self,
        frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
        sent_at: &mut VecDeque<(String, Instant)>,
    ) -> Result<(), SessionEnd> {
        self.last_frame = Instant::now();
        let Some(text) = read_frame(&mut self.socket, frame, VENUE)
            .await
            .map_err(disconnected)?
        else {
            return Ok(());
        };
        let message: WsFrame<'_> =
            serde_json::from_str(&text).map_err(|error| SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter sent invalid JSON ({error}): {text}")),
                connected: true,
            })?;
        // Replies to `jsonapi/sendtx` / `jsonapi/sendtxbatch` carry our request
        // `id`, including refusals (`{"error":{"code":...,"message":...},"id":...}`).
        // Match them before `error_frame` so normal transaction rejections are
        // handled as order/cancel rejections instead of triggering `SessionEnd::Fatal`.
        if let Some(id) = message.id.as_deref()
            && self.orders.has_in_flight_id(id)
        {
            if let Some(pos) = sent_at.iter().position(|(sent_id, _)| sent_id == id) {
                sent_at.remove(pos);
            }
            let reply = ws_send_reply_view(&message, &text);
            let events = self
                .orders
                .on_send_reply_view(id, reply, now_timestamp_ns())
                .map_err(|error| SessionEnd::Fatal {
                    error,
                    connected: true,
                })?;
            self.output.emit_all(events);
            return Ok(());
        }
        if let Some(error) = message.error.filter(|raw| raw.get() != "null") {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter websocket error: {error}")),
                connected: true,
            });
        }
        if message.kind.as_deref() == Some("error") {
            return Err(SessionEnd::Fatal {
                error: ExecutionError::new(format!("Lighter websocket error: {text}")),
                connected: true,
            });
        }
        let events = self
            .orders
            .on_ws_frame(
                message.kind.as_deref().unwrap_or_default(),
                message.channel.as_deref().unwrap_or_default(),
                message.orders,
                message.trades,
                message.txs,
                now_timestamp_ns(),
            )
            .map_err(|error| SessionEnd::Fatal {
                error,
                connected: true,
            })?;
        self.output.emit_all(events);
        Ok(())
    }

    /// Sign and send queued batches over WebSocket (`jsonapi/sendtx` /
    /// `jsonapi/sendtxbatch`), pipelining up to `MAX_IN_FLIGHT_TXS` without
    /// waiting for earlier replies.
    async fn flush(&mut self, sent_at: &mut VecDeque<(String, Instant)>) -> Result<(), SessionEnd> {
        if self.orders.needs_nonce() {
            if !self.orders.has_queued_requests() || self.orders.has_in_flight() {
                return Ok(());
            }
            match self.rest.next_nonce().await {
                Ok(nonce) => self.orders.set_next_nonce(nonce),
                Err(error) => {
                    return Err(disconnected(format!("Lighter nonce read failed: {error}")));
                }
            }
        }
        while self.orders.can_send() {
            let batch = self
                .orders
                .take_batch(now_timestamp_ns())
                .map_err(|error| SessionEnd::Fatal {
                    error: ExecutionError::new(error),
                    connected: true,
                })?;
            let Some(batch) = batch else {
                break;
            };
            let text = batch.ws_message();
            let started = now_timestamp_ns();
            let sent = send_text(&mut self.socket, text).await;
            let done = sent.is_ok().then(now_timestamp_ns);
            self.untimed
                .sent(&self.output, &batch.requests, started, done);
            if let Err(error) = sent {
                return Err(disconnected(format!("Lighter send failed: {error}")));
            }
            sent_at.push_back((batch.id, Instant::now()));
        }
        Ok(())
    }

    /// Replace the connection with a freshly subscribed one, so the private
    /// channels never outlive their auth token.
    async fn renew_connection(&mut self) -> Result<(), SessionEnd> {
        let token = self
            .auth
            .fresh(&mut self.orders)
            .map_err(|error| SessionEnd::Fatal {
                error: ExecutionError::new(error),
                connected: true,
            })?;
        let market = self.orders.units().market_index;
        match open_session(&self.websocket_url, &self.rest, market, &token).await {
            Ok(socket) => {
                let old = std::mem::replace(&mut self.socket, socket);
                drop(old);
                self.opened = Instant::now();
                self.last_frame = Instant::now();
                Ok(())
            }
            // Recovery reconnects, and settles anything missed meanwhile.
            Err(error) => Err(disconnected(format!("Lighter renewal failed: {error}"))),
        }
    }

    /// Cancel everything on the market before the venue stops: read the
    /// nonce again, as the last batch's outcome may be unknown, and send one
    /// market-wide cancel-all.
    async fn cancel_everything(&mut self) {
        let result = async {
            let nonce = self.rest.next_nonce().await?;
            self.orders.set_next_nonce(nonce);
            let batch = self.orders.cancel_all_batch(now_timestamp_ns())?;
            match self.rest.send(&batch).await? {
                SendReply::Accepted(_) => Ok(()),
                SendReply::Refused { code, message } => Err(format!(
                    "Lighter refused the cancel-all ({code:?}): {message}"
                )),
            }
        }
        .await;
        if let Err(error) = result {
            eprintln!(
                "Lighter could not cancel resting orders ({error}); check the account by hand"
            );
        }
    }
}

/// An error frame's error: `{"error": {...}}` or `{"type": "error", ...}`.
fn error_frame(message: &Value) -> Option<&Value> {
    message
        .get("error")
        .filter(|error| !error.is_null())
        .or_else(|| (message["type"] == "error").then_some(message))
}

#[derive(Deserialize)]
struct WsFrame<'a> {
    #[serde(rename = "type", default)]
    kind: Option<Cow<'a, str>>,
    #[serde(default)]
    channel: Option<Cow<'a, str>>,
    #[serde(default)]
    id: Option<Cow<'a, str>>,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    error: Option<&'a RawValue>,
    #[serde(borrow, default)]
    tx_hash: Option<&'a RawValue>,
    #[serde(borrow, default)]
    orders: Option<&'a RawValue>,
    #[serde(borrow, default)]
    trades: Option<&'a RawValue>,
    #[serde(borrow, default)]
    txs: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct WsError<'a> {
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<Cow<'a, str>>,
}

/// Convert a WebSocket `jsonapi/sendtx` / `jsonapi/sendtxbatch` reply frame
/// (matched by `id`) into a [`SendReplyView`] without building a `Value` tree.
///
/// Lighter returns `{"error":{"code":...,"message":"..."},"id":"..."}` on
/// refusal and `{"code":200,"id":"...","tx_hash":...}` on acceptance.
fn ws_send_reply_view<'a>(
    frame: &'a WsFrame<'a>,
    raw_text: &'a tokio_tungstenite::tungstenite::Utf8Bytes,
) -> SendReplyView<'a> {
    if let Some(error_raw) = frame.error.filter(|raw| raw.get() != "null") {
        let parsed = serde_json::from_str::<WsError<'a>>(error_raw.get()).ok();
        let code = parsed.as_ref().and_then(|e| e.code);
        let message = parsed
            .and_then(|e| e.message)
            .unwrap_or_else(|| Cow::Borrowed(error_raw.get()));
        return SendReplyView::Refused { code, message };
    }
    if frame.code == Some(200) {
        let hashes = frame
            .tx_hash
            .map(parse_raw_hashes)
            .unwrap_or_default();
        SendReplyView::Accepted {
            hashes,
            raw: raw_text,
        }
    } else {
        SendReplyView::Refused {
            code: frame.code,
            message: frame
                .message
                .as_deref()
                .map(Cow::Borrowed)
                .unwrap_or(Cow::Borrowed(raw_text.as_str())),
        }
    }
}

fn parse_raw_hashes<'a>(raw: &'a RawValue) -> Vec<Cow<'a, str>> {
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'"') => serde_json::from_str::<Cow<'a, str>>(text)
            .map(|hash| vec![hash])
            .unwrap_or_default(),
        Some(b'[') => serde_json::from_str::<Vec<Cow<'a, str>>>(text).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Connect and subscribe to the account's orders on `market_index`, its
/// trades, and its transactions.
async fn open_session(
    url: &str,
    rest: &Rest,
    market_index: i64,
    auth: &str,
) -> Result<Socket, String> {
    let mut socket = connect(url).await?;
    let account = rest.account_index;
    let subscriptions = [
        json!({"type": "subscribe", "channel": format!("account_orders/{market_index}/{account}"), "auth": auth}),
        json!({"type": "subscribe", "channel": format!("account_all_trades/{account}")}),
        json!({"type": "subscribe", "channel": format!("account_tx/{account}"), "auth": auth}),
    ];
    for subscribe in &subscriptions {
        send_json(&mut socket, subscribe).await?;
    }
    // The order and trade channels answer with a snapshot; the transaction
    // channel sends only updates.
    let mut pending = vec!["account_orders", "account_all_trades"];
    within(HANDSHAKE_TIMEOUT, "the subscriptions", async {
        while !pending.is_empty() {
            let message = next_json(&mut socket, VENUE).await?;
            if let Some(error) = error_frame(&message) {
                return Err(format!("Lighter refused a subscription: {error}"));
            }
            let kind = message["type"].as_str().unwrap_or_default();
            if let Some(channel) = kind
                .strip_prefix("subscribed/")
                .or_else(|| kind.strip_prefix("update/"))
            {
                pending.retain(|pending| *pending != channel);
            }
        }
        Ok(())
    })
    .await?;
    Ok(socket)
}

/// One order the account rests, as `accountActiveOrders` lists it; only
/// printed.
#[derive(Debug)]
#[allow(dead_code)]
struct RestingLighterOrder(Value);

/// The account's orders at startup: listed by `accountActiveOrders` across
/// every market, and cancelled by the venue's order index (orders placed in
/// the app have no client order index). An order on another market is reported
/// so startup still refuses after cancelling this market's orders.
struct RestingLighterOrders<'a> {
    runtime: &'a tokio::runtime::Runtime,
    rest: &'a Rest,
    orders: &'a mut LighterOrders,
    auth: &'a mut AuthCache,
}

impl RestingAtStartup for RestingLighterOrders<'_> {
    type Order = RestingLighterOrder;

    fn resting_orders(&mut self) -> Result<RestingOrders<RestingLighterOrder>, ExecutionError> {
        let token = self.auth.get(self.orders).map_err(ExecutionError::new)?;
        let resting = self
            .runtime
            .block_on(self.rest.active_orders(None, &token))
            .map_err(ExecutionError::new)?;
        let market = self.orders.units().market_index;
        let mut own = Vec::new();
        let mut other_market = None;
        for order in resting {
            if order["market_index"].as_i64() != Some(market) {
                if other_market.is_none() {
                    other_market = Some(ExecutionError::new(format!(
                        "Lighter account {} rests an order on market {}, not this strategy's \
                         {market}; one account trades one strategy",
                        self.rest.account_index, order["market_index"]
                    )));
                }
                continue;
            }
            own.push(RestingLighterOrder(order));
        }
        Ok(RestingOrders::with_other_market(own, other_market))
    }

    fn cancel(&mut self, resting: &[RestingLighterOrder]) -> Result<(), ExecutionError> {
        let indexes: Vec<i64> = resting
            .iter()
            .filter_map(|order| order.0["order_index"].as_i64())
            .collect();
        if indexes.is_empty() {
            return Ok(());
        }
        self.runtime
            .block_on(async {
                for chunk in indexes.chunks(super::orders::MAX_BATCH) {
                    let batch = self
                        .orders
                        .startup_cancel_batch(chunk, now_timestamp_ns())?;
                    match self.rest.send(&batch).await? {
                        SendReply::Accepted(_) => {}
                        SendReply::Refused { code, message } => {
                            // No nonce was consumed; read it again.
                            self.orders.set_next_nonce(self.rest.next_nonce().await?);
                            return Err(format!(
                                "Lighter refused the startup cancels ({code:?}): {message}"
                            ));
                        }
                    }
                }
                Ok(())
            })
            .map_err(ExecutionError::new)
    }
}
