//! The Binance recorder end to end, against a fake `exchangeInfo` and
//! websockets.

use super::*;
use crate::test_env::{
    run_until_done, scripted_socket, segment_definition, segment_files, serve_json, silent_socket,
    with_recorder_env,
};
use std::sync::atomic::Ordering;

/// The documented `exchangeInfo` shapes, trimmed: `BTCUSDT` on spot and
/// USD-M, and `DOGEUSDT`, which no sidecar names, on USD-M.
/// Binance refuses this machine, so these are not copied from live responses.
fn exchange_info(target: &str) -> (u16, JsonValue) {
    let symbol = |symbol: &str, base: &str| {
        json!({
            "symbol": symbol, "status": "TRADING", "baseAsset": base, "quoteAsset": "USDT",
            "contractType": "PERPETUAL", "marginAsset": "USDT",
            "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
                {"filterType": "LOT_SIZE", "stepSize": "1"}
            ]
        })
    };
    if let Some(query) = target.strip_prefix("/api/v3/exchangeInfo?symbols=") {
        if query.contains("NOPE") {
            return (400, json!({"code": -1121, "msg": "Invalid symbol."}));
        }
        return (200, json!({"symbols": [symbol("BTCUSDT", "BTC")]}));
    }
    if target == "/fapi/v1/exchangeInfo" {
        return (
            200,
            json!({"symbols": [symbol("BTCUSDT", "BTC"), symbol("DOGEUSDT", "DOGE")]}),
        );
    }
    (404, json!({"msg": target}))
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `exchangeInfo`, `markets` recorded, the spot and
/// USD-M websockets at `spot_ws` and `usdm_ws`, the partial book stream (no
/// REST depth snapshots), and `category` as `BINANCE_CATEGORY`.
fn with_binance(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    sockets: (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_binance_vars(runtime, name, markets, sockets, category, None, &[], body);
}

/// [`with_binance`], with REST also serving `depth` as every depth snapshot,
/// and then `vars` set over its own.
#[allow(clippy::too_many_arguments)]
pub(super) fn with_binance_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, usdm_ws): (&str, &str),
    category: Option<&str>,
    depth: Option<JsonValue>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(move |target, _| match &depth {
        Some(depth) if target.contains("/depth?") => (200, depth.clone()),
        _ => exchange_info(target),
    }));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BINANCE_SPOT_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_USDM_REST_URL", Some(rest_url.as_str())),
            ("BINANCE_SPOT_WS_URL", Some(spot_ws)),
            ("BINANCE_USDM_WS_URL", Some(usdm_ws)),
            ("BINANCE_PERP_WS_URL", None),
            ("BINANCE_WS_URL", None),
            ("BINANCE_BOOK_STREAM", Some("partial")),
            ("BINANCE_DEPTH_LEVELS", None),
            ("BINANCE_DEPTH_INTERVAL", None),
            ("BINANCE_BOOK_TICKER", None),
            ("BINANCE_USDM_FAST_DEPTH", None),
            ("BINANCE_SPOT_SBE", None),
            ("BINANCE_SBE_API_KEY", None),
            ("BINANCE_SPOT_SBE_WS_URL", None),
            ("BINANCE_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop:
/// otherwise USD-M keeps the process alive, systemd never restarts it, and
/// spot is not recorded until someone notices.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_close",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        (&spot.url, &usdm.url),
        None,
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                error
                    .to_string()
                    .contains("Binance spot websocket closed by the venue"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, usdm) =
        runtime.block_on(async { (scripted_socket(0, Vec::new()).await, silent_socket().await) });
    with_binance(
        &runtime,
        "binance_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &usdm.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(spot.connections.load(Ordering::SeqCst), 1);
            assert_eq!(
                usdm.connections.load(Ordering::SeqCst),
                0,
                "perp is another unit's"
            );
            let venue = root.join("market_data").join("binance");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("usdm").exists(), "nothing written for perp");
        },
    );
}

/// The host lists only category and symbol; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A market with no sidecar then replays by that name.
#[test]
fn a_newly_listed_market_records_and_replays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "DOGEUSDT",
            "U": 10, "u": 11, "pu": 9,
            "b": [["0.2", "5"]], "a": [["0.2001", "6"]]
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![depth]));
    with_binance(
        &runtime,
        "binance_definition",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: binance::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BINANCE.DOGEUSDTP");
            assert_eq!(definition.category, binance::Category::Perp);
            assert_eq!(definition.tick_size, "0.00001");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BINANCE.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
        },
    );
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (markets, category, error) in [
        (&[("spot", "NOPEUSDT")][..], None, "Invalid symbol"),
        (
            &[("perp", "NOPEUSDT")],
            None,
            "Binance lists no perp symbol NOPEUSDT",
        ),
        (
            &[("perp", "BTCUSDT"), ("perp", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
            Some("spot"),
            "BINANCE_CATEGORY=spot records no perp market BTCUSDT",
        ),
    ] {
        with_binance(
            &runtime,
            "binance_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // An instrument ID is not a Binance market.
    with_binance(
        &runtime,
        "binance_ids",
        &[("spot", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |root| {
            crate::test_env::write_recorded_instruments(root, &["BINANCE.BTCUSDT"]);
            assert!(runtime.block_on(Config::from_env()).is_err());
        },
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_binance(
        &runtime,
        "binance_reload",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| {
            let config = runtime.block_on(Config::from_env()).expect("startup");
            let names: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.instrument_symbol.as_str())
                .collect();
            assert_eq!(names, ["BTCUSDT", "BTCUSDTP"]);
            crate::archive_lock::claim(&config.data_dir).expect("startup claims the archive");
            runtime
                .block_on(Config::from_env())
                .expect("a config reload while this process holds the archive");
        },
    );
}

/// Partial-depth book snapshots older than `min_event_timestamp_ns` must not
/// be dropped, while stale trades older than the lookback are still filtered.
#[test]
fn partial_depth_older_than_lookback_is_not_dropped() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let old_ms = chrono::Utc::now().timestamp_millis() - 3_600_000;
    let stale_depth = json!({
        "stream": "dogeusdt@depth20@100ms",
        "data": {
            "e": "depthUpdate",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "U": 10,
            "u": 11,
            "pu": 9,
            "b": [["0.2", "5"]],
            "a": [["0.2001", "6"]]
        }
    });
    let stale_trade = json!({
        "stream": "dogeusdt@trade",
        "data": {
            "e": "trade",
            "E": old_ms,
            "T": old_ms,
            "s": "DOGEUSDT",
            "t": 1,
            "p": "0.20005",
            "q": "10",
            "m": false,
            "X": "MARKET"
        }
    });
    let usdm = runtime.block_on(scripted_socket(0, vec![stale_depth, stale_trade]));
    with_binance(
        &runtime,
        "binance_lookback",
        &[("perp", "DOGEUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/binance/usdm/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let event_types: Vec<String> = reader
                .map(|row| match row.unwrap() {
                    apache_avro::types::Value::Record(fields) => fields
                        .into_iter()
                        .find(|(name, _)| name == "eventType")
                        .and_then(|(_, value)| match value {
                            apache_avro::types::Value::Enum(_, label) => Some(label),
                            _ => None,
                        })
                        .expect("eventType enum"),
                    other => panic!("expected record, got {other:?}"),
                })
                .collect();
            assert_eq!(
                event_types,
                vec!["Snapshot".to_string()],
                "partial-depth snapshot must be kept even when older than the lookback, while stale trade is dropped"
            );
        },
    );
}

/// A connection that stops sending frames (including pongs to our pings),
/// without closing, ends the recorder within `SILENCE_LIMIT`.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let usdm = runtime.block_on(silent_socket());
    with_binance(
        &runtime,
        "binance_silent",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &usdm.url),
        Some("perp"),
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("silent");
            assert!(
                error
                    .to_string()
                    .contains("Binance usdm websocket silent for"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn stream_urls_include_book_ticker_fast_depth_and_spot_sbe_when_configured() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Default diff mode: Spot has @bookTicker, USD-M has @bookTicker + @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_default",
        &[("spot", "BTCUSDT"), ("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        None,
        None,
        &[("BINANCE_BOOK_STREAM", Some("diff"))],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let sym = "BTCUSDT".to_string();
            let spot_url = config.ws_url_for(BinanceCategory::Spot, [&sym]).unwrap();
            assert_eq!(
                spot_url,
                "ws://spot/stream?streams=btcusdt@depth@100ms/btcusdt@trade/btcusdt@bookTicker"
            );
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@100ms/btcusdt@trade/btcusdt@bookTicker/btcusdt@depth@0ms"
            );
        },
    );

    // Explicit opt-out of @bookTicker and @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_opt_out",
        &[("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("perp"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_BOOK_TICKER", Some("false")),
            ("BINANCE_USDM_FAST_DEPTH", Some("0")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let sym = "BTCUSDT".to_string();
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@100ms/btcusdt@trade"
            );
        },
    );

    // Spot SBE auto-enables when BINANCE_SBE_API_KEY is set and fails fast if
    // BINANCE_SPOT_SBE=true without any API key.
    with_binance_vars(
        &runtime,
        "binance_streams_sbe",
        &[("spot", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("spot"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SBE_API_KEY", Some("test-ed25519-key")),
            ("BINANCE_SPOT_SBE_WS_URL", Some("ws://spot-sbe")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            assert!(config.uses_sbe(BinanceCategory::Spot));
            let sym = "BTCUSDT".to_string();
            let spot_url = config.ws_url_for(BinanceCategory::Spot, [&sym]).unwrap();
            assert_eq!(
                spot_url,
                "ws://spot-sbe/stream?streams=btcusdt@depth/btcusdt@trade/btcusdt@bestBidAsk"
            );
        },
    );
    with_binance_vars(
        &runtime,
        "binance_streams_sbe_missing_key",
        &[("spot", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("spot"),
        None,
        &[
            ("BINANCE_SPOT_SBE", Some("true")),
            ("BINANCE_SBE_API_KEY", Some("  ")),
            ("BINANCE_API_KEY", None),
        ],
        |_| {
            let err = runtime.block_on(Config::from_env()).err().expect("missing key");
            assert!(format!("{err:#}").contains("BINANCE_SBE_API_KEY"), "{err:#}");
        },
    );

    // Empty BINANCE_SBE_API_KEY="" must not auto-enable SBE; BINANCE_SPOT_SBE=true
    // without a key must not fail BINANCE_CATEGORY=perp; uppercase "0MS" must
    // normalize and avoid duplicate @depth@0ms.
    with_binance_vars(
        &runtime,
        "binance_streams_edge_cases",
        &[("perp", "BTCUSDT")],
        ("ws://spot", "ws://usdm"),
        Some("perp"),
        None,
        &[
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SPOT_SBE", Some("true")),
            ("BINANCE_SBE_API_KEY", Some("")),
            ("BINANCE_API_KEY", None),
            ("BINANCE_DEPTH_INTERVAL", Some(" 0MS ")),
            ("BINANCE_BOOK_TICKER", Some("")),
        ],
        |_| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            assert!(!config.uses_sbe(BinanceCategory::Usdm));
            assert!(config.book_ticker, "empty bool env falls back to default true");
            let sym = "BTCUSDT".to_string();
            let usdm_url = config.ws_url_for(BinanceCategory::Usdm, [&sym]).unwrap();
            assert_eq!(
                usdm_url,
                "ws://usdm/stream?streams=btcusdt@depth@0ms/btcusdt@trade/btcusdt@bookTicker"
            );
        },
    );
}

#[test]
fn usdm_book_ticker_and_fast_depth_arbitrate_and_survive_fast_gap() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let rest_snapshot = json!({
        "lastUpdateId": 100,
        "E": now_ms,
        "T": now_ms,
        "bids": [["100.0", "5.0"], ["99.0", "4.0"]],
        "asks": [["101.0", "6.0"], ["102.0", "7.0"]]
    });
    let depth_served = Arc::new(Notify::new());
    let depth_served_rest = depth_served.clone();
    let rest_url = runtime.block_on(serve_json(move |target, _| {
        if target.contains("/depth?") {
            depth_served_rest.notify_one();
            (200, rest_snapshot.clone())
        } else {
            exchange_info(target)
        }
    }));

    // 1. Canonical @depth@100ms bridging snapshot (U=100, u=102)
    // 2. Contiguous @depth@0ms fast diff (pu=102, u=104) setting 100.5 -> 2.0
    // 3. Fresh @bookTicker (u=106) overlaying top 100.6 -> 1.5
    // 4. Gapped @depth@0ms (pu=105 != 104) — must NOT clear book or trigger REST resync
    // 5. Canonical @depth@100ms catching up (pu=102, u=108)
    let frames = vec![
        json!({
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate", "E": now_ms, "T": now_ms, "s": "BTCUSDT",
                "U": 100, "u": 102, "pu": 99,
                "b": [["100.0", "6.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@depth@0ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 5, "T": now_ms + 5, "s": "BTCUSDT",
                "U": 103, "u": 104, "pu": 102,
                "b": [["100.5", "2.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@bookTicker",
            "data": {
                "e": "bookTicker", "u": 106, "E": now_ms + 10, "T": now_ms + 10,
                "s": "BTCUSDT", "b": "100.6", "B": "1.5", "a": "101.0", "A": "6.0"
            }
        }),
        json!({
            "stream": "btcusdt@depth@0ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 15, "T": now_ms + 15, "s": "BTCUSDT",
                "U": 106, "u": 107, "pu": 105,
                "b": [["99.0", "999.0"]], "a": []
            }
        }),
        json!({
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate", "E": now_ms + 100, "T": now_ms + 100, "s": "BTCUSDT",
                "U": 103, "u": 108, "pu": 102,
                "b": [["100.5", "0.0"], ["100.6", "1.5"], ["99.0", "10.0"]], "a": []
            }
        }),
    ];
    let ws_url = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut iter = frames.into_iter();
            if let Some(first) = iter.next() {
                let _ = ws.send(Message::Text(first.to_string().into())).await;
                // Wait for the recorder's REST snapshot fetch to complete before
                // sending fast-depth and BBO frames.
                depth_served.notified().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            for frame in iter {
                let _ = ws.send(Message::Text(frame.to_string().into())).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = ws.send(Message::Close(None)).await;
        });
        format!("ws://{addr}")
    });
    with_binance_vars(
        &runtime,
        "binance_usdm_arb",
        &[("perp", "BTCUSDT")],
        ("ws://unused", &ws_url),
        Some("perp"),
        None,
        &[
            ("BINANCE_USDM_REST_URL", Some(&rest_url)),
            ("BINANCE_BOOK_STREAM", Some("diff")),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let files = segment_files(&root.join("market_data/binance/usdm/events/BTCUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let updates = crate::replay::replay_binance_archive_file(
                &files[0],
                &monte_core::InstrumentId::from("BINANCE.BTCUSDTP"),
            )
            .unwrap();
            // Verify no empty snapshot (gap) was emitted, @depth@0ms (100.5 -> 2.0)
            // arrived before @bookTicker (100.6), and gapped @depth@0ms (99.0 -> 999.0)
            // never reached replay.
            let mut book = crate::local_book::LocalBook::default();
            let mut saw_fast_depth_price = false;
            let mut saw_bbo_price = false;
            for update in updates {
                match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snap),
                    ) => {
                        assert!(
                            !snap.bids.is_empty(),
                            "@depth@0ms gap must not emit an empty unseed snapshot"
                        );
                        let bids: Vec<_> = snap
                            .bids
                            .iter()
                            .map(|l| Level { price: l.price, size: l.quantity() })
                            .collect();
                        let asks: Vec<_> = snap
                            .asks
                            .iter()
                            .map(|l| Level { price: l.price, size: l.quantity() })
                            .collect();
                        book.reset(&bids, &asks);
                    }
                    monte_engine::MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(update),
                    ) => {
                        let changes: Vec<_> = update
                            .updates
                            .iter()
                            .map(|u| LevelChange {
                                side: u.side,
                                price: u.price,
                                size: u.qty_after,
                            })
                            .collect();
                        book.apply(&changes);
                        if book.best_bid() == Some(100.5) && book.size_at(Side::Buy, 100.5) == 2.0 {
                            assert!(!saw_bbo_price, "@depth@0ms should precede @bookTicker");
                            saw_fast_depth_price = true;
                        }
                        if book.best_bid() == Some(100.6) {
                            saw_bbo_price = true;
                        }
                        assert_ne!(
                            book.size_at(Side::Buy, 99.0),
                            999.0,
                            "gapped @depth@0ms update must be dropped"
                        );
                    }
                    _ => {}
                }
            }
            assert!(
                saw_fast_depth_price,
                "expected @depth@0ms fast diff 100.5 -> 2.0 to reach replay"
            );
            assert!(saw_bbo_price, "expected @bookTicker BBO 100.6 to reach replay");
            assert_eq!(book.best_bid(), Some(100.6));
            assert_eq!(book.size_at(Side::Buy, 99.0), 10.0);
        },
    );
}

#[test]
fn spot_sbe_binary_streams_authenticate_record_and_replay() {
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();
    let rest_snapshot = json!({
        "lastUpdateId": 500,
        "bids": [["100.0", "5.0"], ["99.0", "4.0"]],
        "asks": [["101.0", "6.0"]]
    });
    let depth_served = Arc::new(Notify::new());
    let depth_served_rest = depth_served.clone();
    let rest_url = runtime.block_on(serve_json(move |target, _| {
        if target.contains("/depth?") {
            depth_served_rest.notify_one();
            (200, rest_snapshot.clone())
        } else {
            exchange_info(target)
        }
    }));

    let bin_frames = vec![
        sbe::test_encode::encode_depth_diff(
            now_us,
            501,
            502,
            -2,
            -2,
            &[(10_000, 700)],
            &[],
            "BTCUSDT",
        ),
        sbe::test_encode::encode_best_bid_ask(
            now_us + 1_000,
            505,
            -2,
            -2,
            10_050,
            250,
            10_100,
            600,
            "BTCUSDT",
        ),
        sbe::test_encode::encode_trades(
            now_us + 2_000,
            now_us + 1_900,
            -2,
            -2,
            &[(77, 10_100, 125, false)],
            "BTCUSDT",
        ),
    ];

    let seen_key: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen_key_server = seen_key.clone();
    let ws_url = runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_hdr_async(
                stream,
                move |req: &Request, resp: Response| {
                    if let Some(val) = req.headers().get("X-MBX-APIKEY") {
                        *seen_key_server.lock().unwrap() = val.to_str().ok().map(str::to_owned);
                    }
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            let mut iter = bin_frames.into_iter();
            if let Some(first) = iter.next() {
                let _ = ws.send(Message::Binary(first.into())).await;
                depth_served.notified().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            for frame in iter {
                let _ = ws.send(Message::Binary(frame.into())).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = ws.send(Message::Close(None)).await;
        });
        format!("ws://{addr}")
    });

    with_binance_vars(
        &runtime,
        "binance_spot_sbe",
        &[("spot", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        Some("spot"),
        None,
        &[
            ("BINANCE_SPOT_REST_URL", Some(&rest_url)),
            ("BINANCE_BOOK_STREAM", Some("diff")),
            ("BINANCE_SBE_API_KEY", Some("ed25519-sbe-secret-key")),
            ("BINANCE_SPOT_SBE_WS_URL", Some(&ws_url)),
        ],
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            assert_eq!(
                seen_key.lock().unwrap().as_deref(),
                Some("ed25519-sbe-secret-key"),
                "Spot SBE handshake must send X-MBX-APIKEY"
            );
            let files = segment_files(&root.join("market_data/binance/spot/events/BTCUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let updates = crate::replay::replay_binance_archive_file(
                &files[0],
                &monte_core::InstrumentId::from("BINANCE.BTCUSDT"),
            )
            .unwrap();
            let mut book = crate::local_book::LocalBook::default();
            let mut saw_trade = false;
            for update in updates {
                match &update.payload {
                    monte_engine::MarketDataUpdatePayload::Snapshot(
                        monte_engine::SnapshotUpdate::BookSnapshot(snap),
                    ) => {
                        let bids: Vec<_> = snap
                            .bids
                            .iter()
                            .map(|l| Level { price: l.price, size: l.quantity() })
                            .collect();
                        let asks: Vec<_> = snap
                            .asks
                            .iter()
                            .map(|l| Level { price: l.price, size: l.quantity() })
                            .collect();
                        book.reset(&bids, &asks);
                    }
                    monte_engine::MarketDataUpdatePayload::Level(
                        monte_engine::LevelUpdate::MultiLevelBookUpdate(update),
                    ) => {
                        let changes: Vec<_> = update
                            .updates
                            .iter()
                            .map(|u| LevelChange {
                                side: u.side,
                                price: u.price,
                                size: u.qty_after,
                            })
                            .collect();
                        book.apply(&changes);
                    }
                    monte_engine::MarketDataUpdatePayload::PublicTrade(
                        monte_engine::PublicTradeUpdate::TradeUpdate(update),
                    ) => {
                        assert_eq!(update.price, 101.0);
                        assert_eq!(update.size, 1.25);
                        saw_trade = true;
                    }
                    _ => {}
                }
            }
            assert!(saw_trade, "expected SBE trade to archive and replay");
            assert_eq!(book.best_bid(), Some(100.5));
            assert_eq!(book.size_at(Side::Buy, 100.5), 2.5);
            assert_eq!(book.size_at(Side::Buy, 100.0), 7.0);
        },
    );
}


