//! Bybit recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope, over a
//! synthetic BTCUSDT perp stream at every depth Bybit serves, paced at ten
//! times Bybit's cadence. Run with
//! `cargo test -p monte-market-data --release bybit_recorder_latency -- --ignored --nocapture`.
use super::recorder_tests::with_bybit_vars;
use super::*;
use crate::latency_bench::{STEPS, TrueBook, Window, bench_vars, fake_nats, price, report, size};
use crate::test_env::run_until_done;
use rand::{SeedableRng, rngs::StdRng};
use std::collections::BTreeMap;

/// Each 10 ms step, depth 1 publishes, 50 every 2nd step, 200 every 10th and
/// 1000 every 20th, as Bybit documents.
const CADENCE: [(u16, usize); 4] = [(1, 1), (50, 2), (200, 10), (1000, 20)];

fn levels_json(levels: impl IntoIterator<Item = (i64, f64)>) -> Vec<[String; 2]> {
    levels
        .into_iter()
        .map(|(tick, quantity)| [price(tick), size(quantity)])
        .collect()
}

/// The levels that turn `old` into `new`, zero for a removed one.
fn delta(old: &BTreeMap<i64, f64>, new: &BTreeMap<i64, f64>) -> Vec<(i64, f64)> {
    let mut changes: Vec<_> = old
        .keys()
        .filter(|tick| !new.contains_key(tick))
        .map(|tick| (*tick, 0.0))
        .collect();
    changes.extend(
        new.iter()
            .filter(|(tick, size)| old.get(tick) != Some(size))
            .map(|(tick, size)| (*tick, *size)),
    );
    changes
}

fn stream(seed: u64) -> Vec<Vec<(u16, JsonValue)>> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let mut sent: Vec<Option<Window>> = vec![None; 4];
    let mut update_ids = [0_i64; 4];
    let mut messages = Vec::new();
    let ts0 = chrono::Utc::now().timestamp_millis();
    for step in 0..STEPS {
        let _ = book.step(&mut rng);
        messages.push(Vec::new());
        let seq = step as i64 + 1;
        for (index, (depth, every)) in CADENCE.into_iter().enumerate() {
            if step % every != 0 {
                continue;
            }
            let (bids, asks) = book.window(depth);
            update_ids[index] += 1;
            // Depth 1 sends only snapshots; the others a snapshot first.
            let (message_type, b, a) = match &sent[index] {
                Some((old_bids, old_asks)) if depth > 1 => {
                    ("delta", delta(old_bids, &bids), delta(old_asks, &asks))
                }
                _ => (
                    "snapshot",
                    bids.clone().into_iter().collect(),
                    asks.clone().into_iter().collect(),
                ),
            };
            sent[index] = Some((bids, asks));
            messages.last_mut().unwrap().push((
                depth,
                json!({
                    "topic": format!("orderbook.{depth}.BTCUSDT"),
                    "type": message_type,
                    "ts": ts0 + step as i64 * 10,
                    "cts": ts0 + step as i64 * 10,
                    "data": {
                        "s": "BTCUSDT",
                        "b": levels_json(b),
                        "a": levels_json(a),
                        "u": update_ids[index],
                        "seq": seq,
                    },
                }),
            ));
        }
    }
    messages
}

/// Serves the two connections `bybit_recorder` opens when merging all four
/// depths: fast (`orderbook.1`, `orderbook.50`, `publicTrade`) and deep
/// (`orderbook.200`, `orderbook.1000`), pacing each step a millisecond apart.
async fn paced_split_socket(
    steps: Vec<Vec<(u16, JsonValue)>>,
) -> (String, crate::latency_bench::SendTimes) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let sends = crate::latency_bench::SendTimes::default();
    let kept = sends.clone();
    let venue = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    std::thread::spawn(move || {
        venue.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let mut fast_ws = None;
            let mut deep_ws = None;
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let sub = socket.next().await.unwrap().unwrap().into_text().unwrap();
                if sub.contains("orderbook.200.") || sub.contains("orderbook.1000.") {
                    deep_ws = Some(socket);
                } else {
                    fast_ws = Some(socket);
                }
            }
            let (mut fast_ws, mut deep_ws) = (fast_ws.unwrap(), deep_ws.unwrap());
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(1));
            for step in steps {
                tick.tick().await;
                for (depth, message) in step {
                    let text = message.to_string();
                    kept.lock().unwrap().push(now_timestamp_ns().unwrap());
                    let target = if depth <= 50 {
                        &mut fast_ws
                    } else {
                        &mut deep_ws
                    };
                    target.send(Message::Text(text.into())).await.unwrap();
                }
            }
            let _ = fast_ws.send(Message::Close(None)).await;
            let _ = deep_ws.send(Message::Close(None)).await;
            while fast_ws.next().await.is_some() {}
        })
    });
    (url, sends)
}

#[test]
#[ignore = "benchmark"]
fn bybit_recorder_latency() {
    let steps = stream(7);
    let sent: usize = steps.iter().map(Vec::len).sum();
    let runtime = crate::latency_bench::bench_runtime();
    let (nats_url, latencies) = fake_nats();
    let (linear, sends) = runtime.block_on(paced_split_socket(steps));
    with_bybit_vars(
        &runtime,
        "bybit_latency_bench",
        &[("linear", "BTCUSDT")],
        ("ws://127.0.0.1:1", &linear),
        Some("linear"),
        &[("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200,1000"))]
            .into_iter()
            .chain(bench_vars(&nats_url))
            .collect::<Vec<_>>(),
        |_| {
            // The socket closes once the stream is sent, which ends the
            // recorder with an error.
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    report(sent, &latencies, Some(&sends));
}
