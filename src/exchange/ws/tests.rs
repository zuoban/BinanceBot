use super::*;
use rust_decimal_macros::dec;

struct ExpectWsTarget(&'static str);

impl tokio_tungstenite::tungstenite::handshake::server::Callback for ExpectWsTarget {
    fn on_request(
        self,
        request: &tokio_tungstenite::tungstenite::handshake::server::Request,
        response: tokio_tungstenite::tungstenite::handshake::server::Response,
    ) -> Result<
        tokio_tungstenite::tungstenite::handshake::server::Response,
        tokio_tungstenite::tungstenite::handshake::server::ErrorResponse,
    > {
        assert_eq!(request.uri().path_and_query().unwrap().as_str(), self.0);
        Ok(response)
    }
}

#[test]
fn combined_streams_are_routed_and_decoded_independently() {
    assert_eq!(
        stream_url("BTCUSDT"),
        "wss://fstream.binance.com/market/stream?streams=btcusdt@ticker/btcusdt@markPrice@1s"
    );
    let now = Utc::now();
    let mut times = EventTimes::default();
    let mark = format!(
        r#"{{"stream":"btcusdt@markPrice@1s","data":{{"e":"markPriceUpdate","E":{},"s":"BTCUSDT","p":"100.5"}}}}"#,
        now.timestamp_millis()
    );
    let update = parse_market_update(&mark, "BTCUSDT", now, &mut times).unwrap();
    assert_eq!(update.mark_price, dec!(100.5));
    assert_eq!(update.last_price, Decimal::ZERO);
    let ticker = format!(
        r#"{{"stream":"btcusdt@ticker","data":{{"e":"24hrTicker","E":{},"s":"BTCUSDT","c":"101","o":"100","h":"102","l":"99","v":"3","q":"300"}}}}"#,
        now.timestamp_millis()
    );
    let update = parse_market_update(&ticker, "BTCUSDT", now, &mut times).unwrap();
    assert_eq!(update.last_price, dec!(101));
    assert_eq!(update.mark_price, Decimal::ZERO);
}

#[test]
fn rejects_wrong_symbol_stream_invalid_price_and_old_or_future_events() {
    let now = Utc::now();
    let mut times = EventTimes::default();
    let event = |stream: &str, symbol: &str, price: &str, ms: i64| {
        format!(
            r#"{{"stream":"{stream}","data":{{"e":"markPriceUpdate","E":{ms},"s":"{symbol}","p":"{price}"}}}}"#
        )
    };
    let ms = now.timestamp_millis();
    assert!(parse_market_update(
        &event("ethusdt@markPrice@1s", "BTCUSDT", "1", ms),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "ETHUSDT", "1", ms),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "BTCUSDT", "0", ms),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "BTCUSDT", "1", ms - 16000),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "BTCUSDT", "1", ms + 3000),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "BTCUSDT", "1", ms),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_some());
    assert!(parse_market_update(
        &event("btcusdt@markPrice@1s", "BTCUSDT", "2", ms - 1),
        "BTCUSDT",
        now,
        &mut times
    )
    .is_none());
}

#[tokio::test]
async fn reconnects_and_switches_symbol_without_delivering_old_market_updates() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for (index, symbol) in ["BTCUSDT", "BTCUSDT", "ETHUSDT"].iter().enumerate() {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
            if index == 2 {
                let wrong = serde_json::json!({"stream": "btcusdt@markPrice@1s", "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": "BTCUSDT", "p": "1"}});
                socket.send(Message::Text(wrong.to_string())).await.unwrap();
            }
            let event = serde_json::json!({"stream": format!("{}@markPrice@1s", symbol.to_lowercase()), "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": symbol, "p": "100"}});
            socket.send(Message::Text(event.to_string())).await.unwrap();
            if index == 1 {
                while socket.next().await.is_some() {}
            }
        }
    });
    let (config_tx, config_rx) = watch::channel("BTCUSDT".to_string());
    let (ticker_tx, mut ticker_rx) = broadcast::channel(8);
    let client = tokio::spawn(
        BinanceWsStream::new(config_rx, ticker_tx)
            .run_with_url(move |symbol| format!("ws://{address}/market/stream?symbol={symbol}")),
    );
    async fn receive(receiver: &mut broadcast::Receiver<TickerInfo>) -> TickerInfo {
        tokio::time::timeout(Duration::from_secs(4), receiver.recv())
            .await
            .unwrap()
            .unwrap()
    }
    assert_eq!(receive(&mut ticker_rx).await.symbol, "BTCUSDT");
    assert_eq!(receive(&mut ticker_rx).await.symbol, "BTCUSDT");
    config_tx.send("ETHUSDT".into()).unwrap();
    assert_eq!(receive(&mut ticker_rx).await.symbol, "ETHUSDT");
    assert!(ticker_rx.try_recv().is_err());
    client.abort();
    server.abort();
}

#[tokio::test]
async fn replies_pong_to_ping_and_reconnects_after_idle_read_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (pong_tx, pong_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        // First connection: send Ping, expect Pong, then stay silent to trigger idle timeout.
        let (socket, _) = listener.accept().await.unwrap();
        let mut first = tokio_tungstenite::accept_async(socket).await.unwrap();
        first
            .send(Message::Ping(b"heartbeat".to_vec()))
            .await
            .unwrap();
        while let Some(Ok(frame)) = first.next().await {
            if let Message::Pong(payload) = frame {
                let _ = pong_tx.send(payload);
                break;
            }
        }
        // Second connection after idle watchdog reconnects: deliver fresh mark price.
        let (socket, _) = listener.accept().await.unwrap();
        let mut second = tokio_tungstenite::accept_async(socket).await.unwrap();
        let event = serde_json::json!({
            "stream": "btcusdt@markPrice@1s",
            "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": "BTCUSDT", "p": "105"}
        });
        second.send(Message::Text(event.to_string())).await.unwrap();
        while second.next().await.is_some() {}
    });
    let (_config_tx, config_rx) = watch::channel("BTCUSDT".to_string());
    let (ticker_tx, mut ticker_rx) = broadcast::channel(8);
    let client = tokio::spawn(
        BinanceWsStream::new(config_rx, ticker_tx).run_with_url_and_timeout(
            move |symbol| format!("ws://{address}/market/stream?symbol={symbol}"),
            Duration::from_millis(80),
        ),
    );
    let pong = tokio::time::timeout(Duration::from_secs(2), pong_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pong, b"heartbeat");
    let update = tokio::time::timeout(Duration::from_secs(4), ticker_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.mark_price, dec!(105));
    client.abort();
    server.abort();
}

#[test]
fn ticker_extreme_decimal_values_do_not_overflow() {
    let now = Utc::now();
    let mut times = EventTimes::default();
    let frame = format!(
        r#"{{"stream":"btcusdt@ticker","data":{{"e":"24hrTicker","E":{},"s":"BTCUSDT","c":"{}","o":"0.0000000000000000000000000001","h":"{}","l":"1","v":"1","q":"1"}}}}"#,
        now.timestamp_millis(),
        Decimal::MAX,
        Decimal::MAX,
    );
    let update = parse_market_update(&frame, "BTCUSDT", now, &mut times).unwrap();
    assert_eq!(update.last_price, Decimal::MAX);
    assert_eq!(update.change_percent_24h, Decimal::ZERO);
}

#[test]
fn local_observed_time_preserves_event_age_across_clock_skew() {
    let local_now = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
    let exchange_now = local_now + chrono::Duration::seconds(5);
    let event_ms = (exchange_now - chrono::Duration::seconds(12)).timestamp_millis();
    let mut times = EventTimes::default();
    let frame = format!(
        r#"{{"stream":"btcusdt@markPrice@1s","data":{{"e":"markPriceUpdate","E":{event_ms},"s":"BTCUSDT","p":"100"}}}}"#
    );
    let update = parse_market_update(&frame, "BTCUSDT", exchange_now, &mut times).unwrap();
    let translated = local_observed_time(local_now, exchange_now, update.mark_update_time);
    assert_eq!(translated, local_now - chrono::Duration::seconds(12));
}

#[tokio::test]
async fn rejects_oversized_upstream_ws_frames_and_reconnects_cleanly() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut first = tokio_tungstenite::accept_async(socket).await.unwrap();
        let _ = first
            .send(Message::Text("x".repeat(WS_MAX_FRAME_BYTES + 1024)))
            .await;
        let poisoned = serde_json::json!({
            "stream": "btcusdt@markPrice@1s",
            "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": "BTCUSDT", "p": "999"}
        });
        let _ = first.send(Message::Text(poisoned.to_string())).await;
        while first.next().await.is_some() {}

        let (socket, _) = listener.accept().await.unwrap();
        let mut second = tokio_tungstenite::accept_async(socket).await.unwrap();
        let valid = serde_json::json!({
            "stream": "btcusdt@markPrice@1s",
            "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": "BTCUSDT", "p": "108"}
        });
        second.send(Message::Text(valid.to_string())).await.unwrap();
        while second.next().await.is_some() {}
    });

    let (_config_tx, config_rx) = watch::channel("BTCUSDT".to_string());
    let (ticker_tx, mut ticker_rx) = broadcast::channel(8);
    let client = tokio::spawn(
        BinanceWsStream::new(config_rx, ticker_tx)
            .run_with_url(move |symbol| format!("ws://{address}/market/stream?symbol={symbol}")),
    );
    let update = tokio::time::timeout(Duration::from_secs(4), ticker_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update.mark_price, dec!(108));
    client.abort();
    server.abort();
}

#[tokio::test]
async fn market_stream_hub_multiplexes_pairs_and_sends_live_subscribe_unsubscribe() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sub_tx, mut sub_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        let now_ms = Utc::now().timestamp_millis();
        let btc_mark = serde_json::json!({
            "stream": "btcusdc@markPrice@1s",
            "data": {"e": "markPriceUpdate", "E": now_ms, "s": "BTCUSDC", "p": "50000"}
        });
        ws.send(Message::Text(btc_mark.to_string())).await.unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if let Message::Text(text) = msg {
                let _ = sub_tx.send(text.clone());
                if text.contains("\"SUBSCRIBE\"") && text.contains("ethusdc@markPrice@1s") {
                    let eth_mark = serde_json::json!({
                        "stream": "ethusdc@markPrice@1s",
                        "data": {"e": "markPriceUpdate", "E": Utc::now().timestamp_millis(), "s": "ETHUSDC", "p": "3000"}
                    });
                    ws.send(Message::Text(eth_mark.to_string())).await.unwrap();
                }
            }
        }
    });

    let hub = MarketStreamHub::with_base_url_and_timeout(
        format!("ws://{address}"),
        Duration::from_secs(5),
    );
    let (_btc_cfg_tx, btc_cfg_rx) = watch::channel("BTCUSDC".to_string());
    let (btc_tx, mut btc_rx) = broadcast::channel(8);
    let btc_handle = hub.register(btc_cfg_rx, btc_tx);

    let btc_update = tokio::time::timeout(Duration::from_secs(3), btc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(btc_update.symbol, "BTCUSDC");
    assert_eq!(btc_update.mark_price, dec!(50000));

    // Register a second symbol on the same hub; it should send a live SUBSCRIBE without reconnecting.
    let (_eth_cfg_tx, eth_cfg_rx) = watch::channel("ETHUSDC".to_string());
    let (eth_tx, mut eth_rx) = broadcast::channel(8);
    let eth_handle = hub.register(eth_cfg_rx, eth_tx);

    let subscribe_cmd = tokio::time::timeout(Duration::from_secs(3), sub_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(subscribe_cmd.contains("\"SUBSCRIBE\""));
    assert!(subscribe_cmd.contains("ethusdc@ticker"));
    assert!(subscribe_cmd.contains("ethusdc@markPrice@1s"));

    let eth_update = tokio::time::timeout(Duration::from_secs(3), eth_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(eth_update.symbol, "ETHUSDC");
    assert_eq!(eth_update.mark_price, dec!(3000));

    // Unregister ETH; hub should send live UNSUBSCRIBE.
    eth_handle.abort();
    let unsubscribe_cmd = tokio::time::timeout(Duration::from_secs(3), sub_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(unsubscribe_cmd.contains("\"UNSUBSCRIBE\""));
    assert!(unsubscribe_cmd.contains("ethusdc@ticker"));

    btc_handle.abort();
    server.abort();
}

#[tokio::test]
async fn user_data_hub_rotates_expired_listen_key_and_wakes_symbol_on_order_update() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let key_seq = Arc::new(AtomicUsize::new(0));
    let key_seq_route = Arc::clone(&key_seq);
    let app = Router::new().route(
        "/fapi/v1/listenKey",
        post(move || {
            let seq = key_seq_route.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Json(serde_json::json!({ "listenKey": format!("lk_{seq}") })) }
        })
        .put(|| async { Json(serde_json::json!({})) })
        .delete(|| async { Json(serde_json::json!({})) }),
    );
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}", http_listener.local_addr().unwrap());
    let http_server = tokio::spawn(async move { axum::serve(http_listener, app).await.unwrap() });

    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        // First connection receives listenKeyExpired to trigger immediate rotation.
        let (sock1, _) = ws_listener.accept().await.unwrap();
        let mut ws1 =
            tokio_tungstenite::accept_hdr_async(sock1, ExpectWsTarget("/private/ws/lk_1"))
                .await
                .unwrap();
        ws1.send(Message::Text(
            r#"{"e":"listenKeyExpired","E":1700000000000}"#.to_string(),
        ))
        .await
        .unwrap();

        // Second connection sends an ORDER_TRADE_UPDATE for BTCUSDC SHORT and then BTCUSDC LONG.
        let (sock2, _) = ws_listener.accept().await.unwrap();
        let mut ws2 = tokio_tungstenite::accept_async(sock2).await.unwrap();
        ws2.send(Message::Text(
            r#"{"e":"ORDER_TRADE_UPDATE","E":1700000000500,"o":{"s":"BTCUSDC","ps":"SHORT","x":"TRADE","X":"FILLED"}}"#
                .to_string(),
        ))
        .await
        .unwrap();
        ws2.send(Message::Text(
            r#"{"e":"ORDER_TRADE_UPDATE","E":1700000001000,"o":{"s":"BTCUSDC","ps":"LONG","x":"TRADE","X":"FILLED"}}"#
                .to_string(),
        ))
        .await
        .unwrap();
        while ws2.next().await.is_some() {}
    });

    let mut cfg = crate::config::AppConfig::default().exchange;
    cfg.api_key = "live-user-key".into();
    cfg.api_secret = "live-user-secret".into();
    let client = Arc::new(crate::exchange::BinanceFuturesClient::with_base_url(
        &cfg, http_url,
    ));

    let account_cache = Arc::new(crate::exchange::account_cache::AccountCache::default());
    let position_cache = Arc::new(crate::exchange::position_cache::PositionCache::default());
    let hub = UserDataHub::with_options(
        account_cache,
        position_cache,
        format!("ws://{ws_addr}"),
        Duration::from_secs(60),
        Duration::from_secs(30),
        Duration::from_secs(10),
    );
    let (_long_tx, long_rx) = watch::channel(UserDataScope {
        client: Arc::clone(&client),
        symbol: "BTCUSDC".to_string(),
        leg_scope: crate::config::PositionLegScope::Long,
        is_paper: false,
    });
    let (_short_tx, short_rx) = watch::channel(UserDataScope {
        client,
        symbol: "BTCUSDC".to_string(),
        leg_scope: crate::config::PositionLegScope::Short,
        is_paper: false,
    });
    let (mut long_wakeup_rx, long_task) = hub.register(long_rx);
    let (mut short_wakeup_rx, short_task) = hub.register(short_rx);

    // Wait for both LONG and SHORT wakeups (register + connect + order update for their respective leg).
    tokio::time::timeout(Duration::from_secs(4), async {
        while *long_wakeup_rx.borrow_and_update() < 3 || *short_wakeup_rx.borrow_and_update() < 3 {
            tokio::select! {
                _ = long_wakeup_rx.changed() => {}
                _ = short_wakeup_rx.changed() => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(key_seq.load(Ordering::SeqCst) >= 2);

    long_task.abort();
    short_task.abort();
    ws_server.abort();
    http_server.abort();
}

#[tokio::test]
async fn user_data_hub_closes_listen_key_when_deactivated_during_backoff() {
    use axum::{extract::Query, routing::post, Json, Router};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    let closed_keys = Arc::new(Mutex::new(Vec::<String>::new()));
    let closed_keys_route = Arc::clone(&closed_keys);
    let app = Router::new().route(
        "/fapi/v1/listenKey",
        post(|| async { Json(serde_json::json!({ "listenKey": "lk_cleanup_backoff" })) }).delete(
            move |Query(query): Query<HashMap<String, String>>| {
                let closed = Arc::clone(&closed_keys_route);
                async move {
                    if let Some(key) = query.get("listenKey") {
                        closed.lock().unwrap().push(key.clone());
                    }
                    Json(serde_json::json!({}))
                }
            },
        ),
    );
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}", http_listener.local_addr().unwrap());
    let http_server = tokio::spawn(async move { axum::serve(http_listener, app).await.unwrap() });

    // Point WS to a closed ephemeral port so connect fails immediately and enters backoff.
    let dead_ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_ws_addr = dead_ws_listener.local_addr().unwrap();
    drop(dead_ws_listener);

    let mut cfg = crate::config::AppConfig::default().exchange;
    cfg.api_key = "live-user-key".into();
    cfg.api_secret = "live-user-secret".into();
    let client = Arc::new(crate::exchange::BinanceFuturesClient::with_base_url(
        &cfg, http_url,
    ));

    let hub = UserDataHub::with_options(
        Arc::new(crate::exchange::account_cache::AccountCache::default()),
        Arc::new(crate::exchange::position_cache::PositionCache::default()),
        format!("ws://{dead_ws_addr}"),
        Duration::from_secs(60),
        Duration::from_secs(30),
        Duration::from_secs(5),
    );
    let (scope_tx, scope_rx) = watch::channel(UserDataScope {
        client: Arc::clone(&client),
        symbol: "BTCUSDC".to_string(),
        leg_scope: crate::config::PositionLegScope::Long,
        is_paper: false,
    });
    let (_wakeup_rx, guard_task) = hub.register(scope_rx);

    // Give worker time to create listenKey, fail WS connect, and enter backoff sleep.
    tokio::time::sleep(Duration::from_millis(120)).await;
    // Switch pair to paper mode -> worker must wake from backoff and DELETE the created listenKey!
    scope_tx
        .send(UserDataScope {
            client,
            symbol: "BTCUSDC".to_string(),
            leg_scope: crate::config::PositionLegScope::Long,
            is_paper: true,
        })
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while closed_keys.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        closed_keys.lock().unwrap().as_slice(),
        &["lk_cleanup_backoff".to_string()]
    );

    guard_task.abort();
    http_server.abort();
}

#[tokio::test]
async fn market_stream_hub_indexes_subscribers_by_symbol_across_rotations_and_drops() {
    let dead_ws = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_ws.local_addr().unwrap();
    drop(dead_ws);

    let hub = MarketStreamHub::with_base_url_and_timeout(
        format!("ws://{dead_addr}"),
        Duration::from_secs(5),
    );
    let (_sym1_tx, sym1_rx) = watch::channel("solusdc".to_string());
    let (sym2_tx, sym2_rx) = watch::channel("SOLUSDC".to_string());
    let (t1_tx, mut t1_rx) = broadcast::channel(4);
    let (t2_tx, mut t2_rx) = broadcast::channel(4);

    let g1 = hub.register(sym1_rx, t1_tx);
    let g2 = hub.register(sym2_rx, t2_tx);
    assert_eq!(
        hub.test_desired_symbols().into_iter().collect::<Vec<_>>(),
        vec!["SOLUSDC".to_string()]
    );

    hub.test_dispatch(
        "SOLUSDC",
        TickerInfo {
            symbol: "SOLUSDC".into(),
            mark_price: dec!(125.5),
            ..TickerInfo::default()
        },
    );
    assert_eq!(t1_rx.try_recv().unwrap().mark_price, dec!(125.5));
    assert_eq!(t2_rx.try_recv().unwrap().mark_price, dec!(125.5));

    sym2_tx.send("BTCUSDC".to_string()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while hub.test_desired_symbols().len() != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    hub.test_dispatch(
        "SOLUSDC",
        TickerInfo {
            symbol: "SOLUSDC".into(),
            mark_price: dec!(126),
            ..TickerInfo::default()
        },
    );
    assert_eq!(t1_rx.try_recv().unwrap().mark_price, dec!(126));
    assert!(t2_rx.try_recv().is_err());

    g1.abort();
    let _ = g1.await;
    assert_eq!(
        hub.test_desired_symbols().into_iter().collect::<Vec<_>>(),
        vec!["BTCUSDC".to_string()]
    );
    g2.abort();
    let _ = g2.await;
    assert!(hub.test_desired_symbols().is_empty());
}

#[test]
fn user_data_parser_handles_algo_update_leg_routing_and_invalidation() {
    use super::user_data::{parse_user_data_frame, ParsedUserDataAction};

    let flat_triggered = r#"{"e":"ALGO_UPDATE","E":1770736694138,"ai":4001,"s":"SOLUSDC","c":"msl_1","S":"SELL","ps":"LONG","ot":"STOP_MARKET","at":"CONDITIONAL","cp":true,"X":"TRIGGERED"}"#;
    assert_eq!(
        parse_user_data_frame(flat_triggered),
        ParsedUserDataAction::OrderUpdate {
            symbol: "SOLUSDC".into(),
            position_side: Some("LONG".into()),
            invalidate_caches: true,
        }
    );

    let nested_canceled = r#"{"e":"ALGO_UPDATE","E":1770736694138,"o":{"s":"ETHUSDC","ps":"SHORT","x":"CANCELED","X":"CANCELED"}}"#;
    assert_eq!(
        parse_user_data_frame(nested_canceled),
        ParsedUserDataAction::OrderUpdate {
            symbol: "ETHUSDC".into(),
            position_side: Some("SHORT".into()),
            invalidate_caches: false,
        }
    );
}

#[tokio::test]
async fn kline_stream_hub_deduplicates_warmup_subscribes_and_backfills_gaps() {
    use axum::{extract::Query, routing::get, Json, Router};
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let rest_calls = Arc::new(AtomicUsize::new(0));
    let kline_app = Router::new().route(
        "/fapi/v1/klines",
        get({
            let rest_calls = rest_calls.clone();
            move |Query(q): Query<HashMap<String, String>>| {
                let rest_calls = rest_calls.clone();
                async move {
                    rest_calls.fetch_add(1, Ordering::SeqCst);
                    if q.contains_key("startTime") {
                        // Gap backfill returns bar at 120_000 (missing bar 2 between 60_000 and 180_000).
                        return Json(json!([[
                            120_000i64, "101", "103", "100", "102", "20", 179_999i64, "0", 5, "0",
                            "0", "0"
                        ]]));
                    }
                    Json(json!([[
                        60_000i64, "100", "102", "99", "101", "10", 119_999i64, "0", 5, "0", "0",
                        "0"
                    ]]))
                }
            }
        }),
    );
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_url = format!("http://{}", http_listener.local_addr().unwrap());
    let http_server =
        tokio::spawn(async move { axum::serve(http_listener, kline_app).await.unwrap() });

    let commands_seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cmds_ref = commands_seen.clone();
    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        let (sock, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_hdr_async(sock, ExpectWsTarget("/market/ws"))
            .await
            .unwrap();
        // Wait for initial SUBSCRIBE command.
        if let Some(Ok(Message::Text(txt))) = ws.next().await {
            cmds_ref
                .lock()
                .unwrap()
                .push(serde_json::from_str(&txt).unwrap());
        }
        // Unclosed bar at 180_000 should be ignored.
        ws.send(Message::Text(
            json!({"e":"kline","s":"SOLUSDC","k":{"t":180_000,"T":239_999,"s":"SOLUSDC","i":"1m","o":"102","h":"104","l":"101","c":"103","v":"15","x":false}}).to_string(),
        ))
        .await
        .unwrap();
        // Closed bar at 180_000 skips 120_000 -> hub must backfill 120_000 first, then emit 180_000.
        ws.send(Message::Text(
            json!({"e":"kline","s":"SOLUSDC","k":{"t":180_000,"T":239_999,"s":"SOLUSDC","i":"1m","o":"102","h":"105","l":"101","c":"104","v":"30","x":true}}).to_string(),
        ))
        .await
        .unwrap();
        // Duplicate 180_000 closed bar must be ignored.
        ws.send(Message::Text(
            json!({"e":"kline","s":"SOLUSDC","k":{"t":180_000,"T":239_999,"s":"SOLUSDC","i":"1m","o":"102","h":"105","l":"101","c":"104","v":"30","x":true}}).to_string(),
        ))
        .await
        .unwrap();
        while let Some(Ok(msg)) = ws.next().await {
            if let Ok(txt) = msg.to_text() {
                if let Ok(val) = serde_json::from_str::<Value>(txt) {
                    cmds_ref.lock().unwrap().push(val);
                }
            }
        }
    });

    let client = Arc::new(crate::exchange::BinanceFuturesClient::with_base_url(
        &crate::config::ExchangeConfig::default(),
        http_url,
    ));
    let hub = KlineStreamHub::with_options(format!("ws://{ws_addr}"), Duration::from_secs(5));

    let (sub1, sub2) = tokio::join!(
        hub.subscribe("SOLUSDC", "1m", Some(client.clone()), 50),
        hub.subscribe("SOLUSDC", "1m", Some(client), 50),
    );
    let mut sub1 = sub1.unwrap();
    let mut sub2 = sub2.unwrap();
    assert_eq!(sub1.cached_bars.len(), 1);
    assert_eq!(sub2.cached_bars.len(), 1);
    assert_eq!(sub1.cached_bars[0].open_time_ms, 60_000);
    // Warmup REST was called only once for two subscribers on the same (SOLUSDC, 1m).
    assert_eq!(rest_calls.load(Ordering::SeqCst), 1);

    // Wait for backfilled bar (120_000) followed by closed WS bar (180_000) on both subscribers.
    let bar_a1 = tokio::time::timeout(Duration::from_secs(2), sub1.rx.recv())
        .await
        .unwrap()
        .unwrap();
    let bar_a2 = tokio::time::timeout(Duration::from_secs(2), sub1.rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bar_a1.open_time_ms, 120_000);
    assert_eq!(bar_a2.open_time_ms, 180_000);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), sub1.rx.recv())
            .await
            .is_err()
    );

    let bar_b1 = sub2.rx.recv().await.unwrap();
    let bar_b2 = sub2.rx.recv().await.unwrap();
    assert_eq!(bar_b1.open_time_ms, 120_000);
    assert_eq!(bar_b2.open_time_ms, 180_000);

    // Check dynamic SUBSCRIBE payload contained solusdc@kline_1m (not URL query string).
    assert_eq!(commands_seen.lock().unwrap()[0]["method"], "SUBSCRIBE");
    assert_eq!(
        commands_seen.lock().unwrap()[0]["params"][0],
        "solusdc@kline_1m"
    );

    drop(sub1);
    assert_eq!(hub.active_stream_count(), 1);
    drop(sub2);
    assert_eq!(hub.active_stream_count(), 0);

    ws_server.abort();
    http_server.abort();
}

#[tokio::test]
async fn user_data_stream_times_out_even_when_ping_interval_is_shorter_than_read_timeout() {
    use crate::exchange::account_cache::AccountCache;
    use crate::exchange::position_cache::PositionCache;
    use axum::{routing::post, Json, Router};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let connections = Arc::new(AtomicUsize::new(0));
    let conn_ref = Arc::clone(&connections);
    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let ws_server = tokio::spawn(async move {
        while let Ok((socket, _)) = ws_listener.accept().await {
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            let idx = conn_ref.fetch_add(1, Ordering::SeqCst);
            if idx == 0 {
                // Accept pings without ever sending Pong or any frame back:
                // simulates a blackholed socket while ping_timer ticks repeatedly.
                tokio::time::sleep(Duration::from_secs(2)).await;
            } else {
                let _ = ws.close(None).await;
            }
        }
    });

    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let app = Router::new().route(
        "/fapi/v1/listenKey",
        post(|| async { Json(json!({"listenKey": "test_listen_key_timeout_123456"})) })
            .put(|| async { Json(json!({})) })
            .delete(|| async { Json(json!({})) }),
    );
    let http_server = tokio::spawn(async move {
        let _ = axum::serve(http_listener, app).await;
    });

    let cfg = crate::config::ExchangeConfig {
        api_key: "test-key".into(),
        api_secret: "test-secret".into(),
        ..Default::default()
    };
    let client = Arc::new(crate::exchange::BinanceFuturesClient::with_base_url(
        &cfg,
        format!("http://{http_addr}"),
    ));
    let hub = UserDataHub::with_options(
        Arc::new(AccountCache::default()),
        Arc::new(PositionCache::default()),
        format!("ws://{ws_addr}"),
        Duration::from_secs(60),
        Duration::from_millis(40),  // ping every 40ms
        Duration::from_millis(140), // read timeout 140ms (> 3 pings!)
    );
    let (_scope_tx, scope_rx) = tokio::sync::watch::channel(UserDataScope {
        client,
        symbol: "BTCUSDC".into(),
        leg_scope: crate::config::PositionLegScope::Long,
        is_paper: false,
    });
    let (_sub, reg_task) = hub.register(scope_rx);

    tokio::time::timeout(Duration::from_secs(3), async {
        while connections.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("user_data stream should time out and reconnect despite shorter ping interval");

    reg_task.abort();
    ws_server.abort();
    http_server.abort();
}

#[tokio::test]
async fn kline_hub_warmup_cancellation_does_not_deadlock_next_subscriber() {
    use axum::{routing::get, Json, Router};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let app = Router::new().route(
        "/fapi/v1/klines",
        get(move || {
            let calls_ref = Arc::clone(&calls_ref);
            async move {
                let n = calls_ref.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                Json(json!([[
                    60_000, "100", "105", "95", "102", "10", 119_999, "1000", 5, "5", "500", "0"
                ]]))
            }
        }),
    );
    let http_server = tokio::spawn(async move {
        let _ = axum::serve(http_listener, app).await;
    });

    let client = Arc::new(crate::exchange::BinanceFuturesClient::with_base_url(
        &crate::config::ExchangeConfig::default(),
        format!("http://{http_addr}"),
    ));
    let hub = KlineStreamHub::with_options("ws://127.0.0.1:1".into(), Duration::from_secs(5));

    // Start first subscriber and cancel it mid-warmup.
    let first = tokio::time::timeout(
        Duration::from_millis(60),
        hub.subscribe("BTCUSDC", "1m", Some(client.clone()), 50),
    )
    .await;
    assert!(
        first.is_err(),
        "first warmup should be cancelled by timeout"
    );

    // Second subscriber must NOT deadlock on warmup_in_flight.
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        hub.subscribe("BTCUSDC", "1m", Some(client), 50),
    )
    .await
    .expect("second subscriber should not deadlock after cancelled warmup")
    .unwrap();
    assert_eq!(second.cached_bars.len(), 1);
    assert_eq!(second.cached_bars[0].open_time_ms, 60_000);

    drop(second);
    http_server.abort();
}
