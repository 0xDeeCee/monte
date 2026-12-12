//! Recovering a lost connection, or a batch whose reply never came, without
//! stopping the strategy.
//!
//! Transaction outcomes, order updates, and trades sent while the connection
//! was down are gone, so recovery first makes the account's orders final,
//! then reads how each ended:
//!
//! 1. Reconnect and subscribe, read the API key's nonce again (a batch in
//!    flight may or may not have consumed some), and cancel every order on
//!    the market with one cancel-all. After it executes no order of ours can
//!    fill or change.
//! 2. Settle each open order from the account's active and recently ended
//!    orders, and count the trades it missed from the trade history, read
//!    back to the oldest open order's submission. Trades already counted are
//!    skipped by ID. An order ends once the venue shows it ended and its
//!    trades add up to what the venue says it filled.
//! 3. Check that the account's position is what the counted trades add up
//!    to. A mismatch means something was missed, and is fatal.
//!
//! A placement still queued when the connection dropped never went out, so it
//! is rejected at once. One sent but never shown may or may not have arrived;
//! if the venue never shows it, it is rejected, and the position check covers
//! the case where it filled after all.
//!
//! While recovering, the strategy's submits are refused rather than queued,
//! so no quote goes out at a stale price, and its cancels are recorded as
//! requested: the cancel-all already covers them.

use super::super::orders::{CancelAction, SendReply};
use super::{Session, VENUE, open_session};
use crate::live_session::{
    Interrupt, SessionEnd, Socket, fatal, position_confirmed, read_frame, retry_until,
};
use crate::worker::{WorkerCommand, now_timestamp_ns};
use monte_execution::{ExecutionError, OrderEvent, RejectReason};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// Trades read back before the oldest open order's submission, for clock
/// skew between this host and the venue.
pub(super) const TRADE_LOOKBACK_MS: u64 = 5_000;

impl Session {
    /// Reconnect and settle every open order. An error ends the session.
    pub(super) async fn recover(&mut self, reason: String) -> Result<(), SessionEnd> {
        eprintln!(
            "Lighter connection lost ({reason}); reconnecting to settle {} open orders",
            self.orders.open_orders().len()
        );
        let lost = self.orders.lose_connection(now_timestamp_ns());
        self.output.emit_all(lost);
        let started = Instant::now();
        loop {
            self.reconnect(started + self.limits.reconnect).await?;
            let deadline = Instant::now() + self.limits.settle;
            let interrupt = match self.settle(deadline).await {
                Ok(()) => break,
                Err(interrupt) => interrupt,
            };
            match interrupt {
                Interrupt::Shutdown => return Err(SessionEnd::Shutdown),
                Interrupt::Failed(error) => return Err(fatal(error)),
                Interrupt::Lost(reason) => {
                    eprintln!("Lighter connection lost again ({reason}); reconnecting");
                    self.orders.lose_connection(now_timestamp_ns());
                }
            }
        }
        // Refuse what queued while reconnecting, as settling refused the rest.
        while let Ok(command) = self.commands.try_recv() {
            self.output.answered_locally(&command);
            self.on_recovery_command(command);
        }
        self.last_frame = Instant::now();
        self.opened = Instant::now();
        eprintln!(
            "Lighter reconnected after {:.1}s; position {}",
            started.elapsed().as_secs_f64(),
            self.orders.position_text(self.orders.position())
        );
        Ok(())
    }

    /// Open a subscribed session and cancel every order on the market,
    /// retrying with backoff until `deadline`.
    async fn reconnect(&mut self, deadline: Instant) -> Result<(), SessionEnd> {
        self.socket = retry_until(deadline, "Lighter reconnect", async || {
            self.open_and_cancel_all().await
        })
        .await
        .map_err(|error| {
            fatal(ExecutionError::new(format!(
                "Lighter could not reconnect: {error}"
            )))
        })?;
        Ok(())
    }

    async fn open_and_cancel_all(&mut self) -> Result<Socket, String> {
        let token = self.auth.fresh(&mut self.orders)?;
        let market = self.orders.units().market_index;
        let socket = open_session(&self.websocket_url, &self.rest, market, &token).await?;
        self.orders.set_next_nonce(self.rest.next_nonce().await?);
        if self.orders.has_open_orders() {
            let batch = self.orders.cancel_all_batch(now_timestamp_ns())?;
            let reply = self.rest.send(&batch).await?;
            let refused = matches!(reply, SendReply::Refused { .. });
            self.orders
                .on_send_reply_for(&batch.id, reply.clone(), now_timestamp_ns())
                .map_err(|error| error.to_string())?;
            if refused {
                return Err(format!("Lighter refused the cancel-all: {reply:?}"));
            }
        }
        Ok(socket)
    }

    /// Settle the open orders, then confirm the position, reading again each
    /// poll until `deadline`.
    async fn settle(&mut self, deadline: Instant) -> Result<(), Interrupt> {
        let since = self
            .orders
            .oldest_open_ms()
            .map(|ms| ms.saturating_sub(TRADE_LOOKBACK_MS));
        let market = self.orders.units().market_index;
        while self.orders.has_open_orders() {
            let token = match self.auth.get(&mut self.orders) {
                Ok(token) => token,
                Err(error) => return Err(Interrupt::Failed(ExecutionError::new(error))),
            };
            for read in [
                self.rest.active_orders(Some(market), &token).await,
                self.rest.inactive_orders(market, &token).await,
            ] {
                match read {
                    Ok(orders) => match self.orders.apply_orders(&orders, now_timestamp_ns()) {
                        Ok(events) => self.output.emit_all(events),
                        Err(error) => return Err(Interrupt::Failed(error)),
                    },
                    Err(error) => eprintln!("Lighter order read failed: {error}"),
                }
            }
            if let Some(since) = since {
                match self.rest.trades_since(market, since, &token).await {
                    Ok(trades) => match self.orders.apply_trades(&trades, now_timestamp_ns()) {
                        Ok(events) => self.output.emit_all(events),
                        Err(error) => return Err(Interrupt::Failed(error)),
                    },
                    Err(error) => eprintln!("Lighter trade history read failed: {error}"),
                }
            }
            if !self.orders.has_open_orders() {
                break;
            }
            if Instant::now() >= deadline {
                for index in self.orders.open_orders() {
                    match self.orders.lose(index, now_timestamp_ns()) {
                        Ok(rejected) => self.output.emit(rejected),
                        Err(error) => return Err(Interrupt::Failed(error)),
                    }
                }
                break;
            }
            self.idle(self.limits.poll).await?;
        }
        let expected = self.orders.position();
        loop {
            let read = match self.rest.account().await {
                Ok(account) => self.orders.account_position(&account),
                Err(error) => Err(error),
            };
            let past_deadline = Instant::now() >= deadline;
            let text = |position| self.orders.position_text(position);
            if position_confirmed(VENUE, read, expected, past_deadline, text)
                .map_err(Interrupt::Failed)?
            {
                return Ok(());
            }
            self.idle(self.limits.poll).await?;
        }
    }

    /// Wait `duration`, answering the socket and the strategy's requests.
    async fn idle(&mut self, duration: Duration) -> Result<(), Interrupt> {
        let until = sleep(duration);
        tokio::pin!(until);
        loop {
            tokio::select! {
                _ = &mut until => return Ok(()),
                // Updates and trades for orders being settled are dropped:
                // the order reads and the trade history account for them.
                frame = self.socket.next() => {
                    read_frame(&mut self.socket, frame, VENUE)
                        .await
                        .map_err(Interrupt::Lost)?;
                }
                command = self.commands.recv() => match command {
                    Some(command) => {
                        // Nothing is sent for it: the cancel-all covers a
                        // cancel, and a placement is refused.
                        self.output.answered_locally(&command);
                        self.on_recovery_command(command);
                    }
                    None => return Err(Interrupt::Shutdown),
                },
            }
        }
    }

    fn on_recovery_command(&mut self, command: WorkerCommand) {
        let now = now_timestamp_ns();
        match &command {
            WorkerCommand::Cancel(request) => match self.orders.cancel(request) {
                CancelAction::Queued | CancelAction::Deferred => {
                    // The cancel-all covers it.
                    self.orders.cover_queued_cancels();
                }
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
            WorkerCommand::CancelAll(cancels) => {
                for cancel in cancels {
                    self.on_recovery_command(WorkerCommand::Cancel(cancel.clone()));
                }
            }
            WorkerCommand::Submit(_) | WorkerCommand::Replace(_) => {
                self.output.emit_all(command.rejected(
                    now,
                    RejectReason::NotSent("Lighter is reconnecting".to_owned()),
                ));
            }
        }
    }
}
