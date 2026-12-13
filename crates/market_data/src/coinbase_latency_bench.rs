//! Coinbase recorder latency, receive to publish, the way the live stream
//! reports it: `published_ts_ns - received_ts_ns` of every envelope, over a
//! synthetic BTC-USD `level2` and `matches` stream, one message per
//! millisecond. Run with
//! `cargo test -p monte-market-data --release coinbase_recorder_latency -- --ignored --nocapture`.
use super::tests::with_recorder_env;
use super::*;
use crate::latency_bench::{
    STEPS, SendTimes, TrueBook, bench_vars, fake_nats, price, report, size,
};
use crate::test_env::run_until_done;
use rand::{Rng, SeedableRng, rngs::StdRng};

fn level(bid: bool, time: &str, tick: i64, quantity: f64) -> JsonValue {
    json!({
        "side": if bid { "bid" } else { "offer" },
        "event_time": time,
        "price_level": price(tick),
        "new_quantity": size(quantity),
    })
}

fn stream(seed: u64) -> (Vec<Vec<JsonValue>>, Vec<Vec<JsonValue>>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut book = TrueBook::new(&mut rng);
    let mut sequence = 0;
    let mut next = |channel: &str, time: &str, events: JsonValue| {
        sequence += 1;
        json!({"channel": channel, "timestamp": time, "sequence_num": sequence, "events": events})
    };
    let now = || chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let time = now();
    let (bids, asks) = book.window(1000);
    let levels: Vec<_> = bids
        .iter()
        .map(|(tick, quantity)| level(true, &time, *tick, *quantity))
        .chain(
            asks.iter()
                .map(|(tick, quantity)| level(false, &time, *tick, *quantity)),
        )
        .collect();
    let mut l2_steps = vec![vec![next(
        "l2_data",
        &time,
        json!([{"type": "snapshot", "product_id": "BTC-USD", "updates": levels}]),
    )]];
    let mut trade_steps = vec![Vec::new()];
    let mut trade_sequence = 0i64;
    for _ in 0..STEPS {
        let time = now();
        let changes = book.step(&mut rng);
        let updates: Vec<_> = changes
            .iter()
            .map(|change| level(change.bid, &time, change.tick, change.size))
            .collect();
        l2_steps.push(vec![next(
            "l2_data",
            &time,
            json!([{"type": "update", "product_id": "BTC-USD", "updates": updates}]),
        )]);
        if rng.random_bool(0.2) {
            let (bid, ask) = book.touch();
            let buy = rng.random_bool(0.5);
            trade_sequence += 1;
            trade_steps.push(vec![json!({
                "type": "match",
                "trade_id": rng.random::<u32>(),
                "maker_order_id": "11111111-1111-1111-1111-111111111111",
                "taker_order_id": "22222222-2222-2222-2222-222222222222",
                "side": if buy { "sell" } else { "buy" },
                "size": size(rng.random_range(0.001..1.0)),
                "price": price(if buy { ask } else { bid }),
                "product_id": "BTC-USD",
                "sequence": trade_sequence,
                "time": time,
            })]);
        } else {
            trade_steps.push(Vec::new());
        }
    }
    (l2_steps, trade_steps)
}

/// Drive the Advanced Trade L2 socket and Exchange matches socket from one
/// pacing thread so sends are staggered (never colliding in `report`'s
/// `partition_point` lookup) and Exchange stays open until L2 closes.
fn coordinated_paced_sockets(
    l2_reads: usize,
    l2_steps: Vec<Vec<JsonValue>>,
    exchange_reads: usize,
    trade_steps: Vec<Vec<JsonValue>>,
) -> (String, String, SendTimes) {
    let l2_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l2_listener.set_nonblocking(true).unwrap();
    let l2_url = format!("ws://{}", l2_listener.local_addr().unwrap());

    let ex_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    ex_listener.set_nonblocking(true).unwrap();
    let ex_url = format!("ws://{}", ex_listener.local_addr().unwrap());

    let sends = SendTimes::default();
    let kept = sends.clone();
    let venue = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    std::thread::spawn(move || {
        venue.block_on(async move {
            let l2_listener = tokio::net::TcpListener::from_std(l2_listener).unwrap();
            let ex_listener = tokio::net::TcpListener::from_std(ex_listener).unwrap();

            let accept_and_read = |listener: tokio::net::TcpListener, reads: usize| async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                for _ in 0..reads {
                    socket.next().await;
                }
                socket
            };
            let (mut l2_ws, mut ex_ws) = tokio::join!(
                accept_and_read(l2_listener, l2_reads),
                accept_and_read(ex_listener, exchange_reads),
            );

            let mut tick = tokio::time::interval(Duration::from_millis(1));
            for (l2_frames, trade_frames) in l2_steps.into_iter().zip(trade_steps) {
                tick.tick().await;
                for message in l2_frames {
                    let text = message.to_string();
                    kept.lock()
                        .unwrap()
                        .push(chrono::Utc::now().timestamp_nanos_opt().unwrap());
                    l2_ws.send(Message::Text(text.into())).await.unwrap();
                }
                if !trade_frames.is_empty() {
                    tokio::time::sleep(Duration::from_micros(500)).await;
                    for message in trade_frames {
                        let text = message.to_string();
                        kept.lock()
                            .unwrap()
                            .push(chrono::Utc::now().timestamp_nanos_opt().unwrap());
                        ex_ws.send(Message::Text(text.into())).await.unwrap();
                    }
                }
            }
            // Close L2 first so the recorder exits cleanly without triggering
            // Exchange reconnect attempts during the tail of the benchmark.
            let _ = l2_ws.send(Message::Close(None)).await;
            while l2_ws.next().await.is_some() {}
            let _ = ex_ws.send(Message::Close(None)).await;
        });
    });
    (l2_url, ex_url, sends)
}

#[test]
#[ignore = "benchmark"]
fn coinbase_recorder_latency() {
    let (l2_steps, trade_steps) = stream(7);
    let sent: usize = l2_steps.iter().map(Vec::len).sum::<usize>()
        + trade_steps.iter().map(Vec::len).sum::<usize>();
    let runtime = crate::latency_bench::bench_runtime();
    let (nats_url, latencies) = fake_nats();
    // Two subscribes on Advanced Trade (level2, heartbeats) and one on Exchange (matches, heartbeat).
    let (l2_socket, exchange_socket, sends) =
        coordinated_paced_sockets(2, l2_steps, 1, trade_steps);
    with_recorder_env(
        &runtime,
        "coinbase_latency_bench",
        &["BTC-USD"],
        &[
            ("COINBASE_WS_URL", Some(l2_socket.as_str())),
            ("COINBASE_EXCHANGE_WS_URL", Some(exchange_socket.as_str())),
        ]
        .into_iter()
        .chain(bench_vars(&nats_url))
        .collect::<Vec<_>>(),
        |_| {
            // The L2 socket closes once the stream is sent, which ends the
            // recorder with an error.
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    report(sent, &latencies, Some(&sends));
}
