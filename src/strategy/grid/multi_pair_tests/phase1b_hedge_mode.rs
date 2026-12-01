use super::*;
use crate::config::{
    AppConfig, GridConfig, PositionLegScope, StrategyInstanceConfig, StrategyType,
};
use crate::db::Database;
use crate::exchange::{UserDataHub, UserDataScope};
use crate::telegram::TelegramNotifier;
use axum::{
    body::Bytes,
    extract::{Query, State},
    routing::{delete, get, post},
    Json, Router,
};
use futures_util::SinkExt;
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{atomic::Ordering, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;

fn base_live_grid_config(strategy_id: &str, symbol: &str, direction: GridDirection) -> AppConfig {
    let mut cfg = AppConfig {
        strategy_id: Some(strategy_id.into()),
        strategy_name: Some(format!("{symbol}_{}", direction.leg_str())),
        ..Default::default()
    };
    cfg.exchange.symbol = symbol.into();
    cfg.exchange.api_key = "live-key-phase1b".into();
    cfg.exchange.api_secret = "live-secret-phase1b".into();
    cfg.grid.direction = direction;
    cfg.grid.grid_interval = dec!(1);
    cfg.grid.buy_window = 1;
    cfg.grid.sell_window = 1;
    cfg
}

fn sample_order_json(
    client_order_id: &str,
    order_id: i64,
    symbol: &str,
    side: &str,
    position_side: &str,
    price: &str,
    qty: &str,
) -> Value {
    json!({
        "orderId": order_id,
        "clientOrderId": client_order_id,
        "symbol": symbol,
        "status": "NEW",
        "price": price,
        "avgPrice": "0",
        "origQty": qty,
        "executedQty": "0",
        "side": side,
        "positionSide": position_side,
        "type": "LIMIT",
        "timeInForce": "GTX",
        "updateTime": 1_700_000_000_000i64
    })
}

fn sample_rules() -> SymbolRules {
    SymbolRules {
        symbol: "SOLUSDC".into(),
        tick_size: dec!(0.01),
        price_scale: 2,
        step_size: dec!(0.01),
        quantity_scale: 2,
        min_qty: dec!(0.01),
        min_notional: dec!(5),
        market_step_size: dec!(0.01),
        market_quantity_scale: 2,
        market_min_qty: dec!(0.01),
        market_max_qty: dec!(1000),
        ..Default::default()
    }
}

async fn setup_alert_sink() -> (
    String,
    Arc<Mutex<Vec<Value>>>,
    Arc<Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    #[derive(Clone)]
    struct Sink {
        telegram_msgs: Arc<Mutex<Vec<Value>>>,
        ntfy_msgs: Arc<Mutex<Vec<String>>>,
    }
    let telegram_msgs = Arc::new(Mutex::new(Vec::new()));
    let ntfy_msgs = Arc::new(Mutex::new(Vec::new()));
    let sink = Sink {
        telegram_msgs: Arc::clone(&telegram_msgs),
        ntfy_msgs: Arc::clone(&ntfy_msgs),
    };
    let app = Router::new()
        .route(
            "/bot123456:ABCDEF-token/sendMessage",
            post(
                |State(sink): State<Sink>, Json(body): Json<Value>| async move {
                    sink.telegram_msgs.lock().unwrap().push(body);
                    Json(json!({"ok": true, "result": {"message_id": 1}}))
                },
            ),
        )
        .route(
            "/",
            post(|State(sink): State<Sink>, body: Bytes| async move {
                let text = String::from_utf8_lossy(&body).to_string();
                sink.ntfy_msgs.lock().unwrap().push(text);
                Json(json!({"id": "ntfy-1"}))
            }),
        )
        .with_state(sink);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, telegram_msgs, ntfy_msgs, server)
}

async fn wait_for_alerts(
    telegram_msgs: &Arc<Mutex<Vec<Value>>>,
    ntfy_msgs: &Arc<Mutex<Vec<String>>>,
) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if !telegram_msgs.lock().unwrap().is_empty() && !ntfy_msgs.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("timed out waiting for Telegram and ntfy alerts");
}

#[tokio::test]
async fn hedge_mode_one_way_pauses_and_alerts_telegram_and_ntfy() {
    let (alert_url, telegram_msgs, ntfy_msgs, alert_server) = setup_alert_sink().await;
    let exchange_app = Router::new()
        .route(
            "/fapi/v1/positionSide/dual",
            get(|| async { Json(json!({"dualSidePosition": false})) }),
        )
        .route(
            "/fapi/v1/time",
            get(|| async { Json(json!({"serverTime": Utc::now().timestamp_millis()})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let exchange_url = format!("http://{}", listener.local_addr().unwrap());
    let exchange_server =
        tokio::spawn(async move { axum::serve(listener, exchange_app).await.unwrap() });

    let db = Arc::new(Database::open(":memory:").unwrap());
    db.save_bot_status(BotStatus::Running).unwrap();
    let mut cfg = base_live_grid_config("st_sol_oneway", "SOLUSDC", GridDirection::Long);
    cfg.telegram.enabled = true;
    cfg.telegram.bot_token = "123456:ABCDEF-token".into();
    cfg.telegram.chat_id = "10001".into();
    cfg.ntfy.enabled = true;
    cfg.ntfy.server_url = alert_url.clone();
    cfg.ntfy.topic = "phase1b-topic".into();

    let (tx, rx) = mpsc::channel(8);
    let (_, ticks) = broadcast::channel(4);
    let mut state = AppState::new(cfg.clone(), db.clone(), tx);
    Arc::get_mut(&mut state)
        .unwrap()
        .override_telegram_notifier(TelegramNotifier::with_base_url(
            crate::exchange::client::shared_http_client(),
            alert_url,
        ));
    let client = Arc::new(BinanceFuturesClient::with_base_url(
        &cfg.exchange,
        exchange_url,
    ));
    let mut engine = GridTradingEngine::new(state, client, rx, ticks);

    engine.sync_cycle(true).await;

    assert_eq!(*engine.state.status.read().await, BotStatus::Paused);
    assert_eq!(db.load_bot_status().unwrap(), Some(BotStatus::Paused));
    wait_for_alerts(&telegram_msgs, &ntfy_msgs).await;

    let tg_text = telegram_msgs.lock().unwrap()[0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    let ntfy_text = ntfy_msgs.lock().unwrap()[0].clone();
    assert!(tg_text.contains("未开启双向持仓模式"), "tg_text={tg_text}");
    assert!(tg_text.contains("SOLUSDC"), "tg_text={tg_text}");
    assert!(
        ntfy_text.contains("dualSidePosition"),
        "ntfy_text={ntfy_text}"
    );
    assert!(ntfy_text.contains("SOLUSDC"), "ntfy_text={ntfy_text}");

    alert_server.abort();
    exchange_server.abort();
}

#[tokio::test]
async fn same_symbol_long_short_live_isolation_orders_ws_evidence_and_stats() {
    #[derive(Clone)]
    struct DualLegExchange {
        canceled_ids: Arc<Mutex<Vec<String>>>,
        orders: Arc<Mutex<Vec<Value>>>,
        canceled_orders: Arc<Mutex<HashMap<i64, Value>>>,
    }
    let state = DualLegExchange {
        canceled_ids: Arc::new(Mutex::new(Vec::new())),
        orders: Arc::new(Mutex::new(vec![
            sample_order_json("gb_long_keep", 101, "SOLUSDC", "BUY", "LONG", "99", "1"),
            sample_order_json("gb_short_keep", 202, "SOLUSDC", "SELL", "SHORT", "101", "1"),
            sample_order_json("gb_long_extra", 103, "SOLUSDC", "BUY", "LONG", "98", "1"),
            sample_order_json(
                "gb_short_extra",
                204,
                "SOLUSDC",
                "SELL",
                "SHORT",
                "102",
                "1",
            ),
        ])),
        canceled_orders: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = Router::new()
        .route(
            "/fapi/v1/positionSide/dual",
            get(|| async { Json(json!({"dualSidePosition": true})) }),
        )
        .route(
            "/fapi/v1/time",
            get(|| async { Json(json!({"serverTime": Utc::now().timestamp_millis()})) }),
        )
        .route(
            "/fapi/v1/listenKey",
            post(|| async { Json(json!({"listenKey": "lk_dual_leg"})) })
                .put(|| async { Json(json!({})) })
                .delete(|| async { Json(json!({})) }),
        )
        .route(
            "/fapi/v1/openOrders",
            get(|State(st): State<DualLegExchange>| async move {
                Json(st.orders.lock().unwrap().clone())
            }),
        )
        .route(
            "/fapi/v1/order",
            get(
                |State(st): State<DualLegExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    let target_oid = q.get("orderId").and_then(|s| s.parse::<i64>().ok());
                    let target_cid = q.get("origClientOrderId").cloned();
                    if let Some(found) = target_oid.and_then(|oid| st.canceled_orders.lock().unwrap().get(&oid).cloned()) {
                        return (axum::http::StatusCode::OK, Json(found));
                    }
                    let guard = st.orders.lock().unwrap();
                    if let Some(found) = guard.iter().find(|o| {
                        target_oid.is_some_and(|oid| o["orderId"].as_i64() == Some(oid))
                            || target_cid
                                .as_deref()
                                .is_some_and(|cid| o["clientOrderId"].as_str() == Some(cid))
                    }) {
                        return (axum::http::StatusCode::OK, Json(found.clone()));
                    }
                    (axum::http::StatusCode::NOT_FOUND, Json(json!({"code": -2013, "msg": "Order does not exist."})))
                },
            )
            .delete(
                |State(st): State<DualLegExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    let target_oid = q.get("orderId").and_then(|s| s.parse::<i64>().ok());
                    let target_cid = q.get("origClientOrderId").cloned();
                    let mut guard = st.orders.lock().unwrap();
                    let pos = guard.iter().position(|o| {
                        target_oid.is_some_and(|oid| o["orderId"].as_i64() == Some(oid))
                            || target_cid
                                .as_deref()
                                .is_some_and(|cid| o["clientOrderId"].as_str() == Some(cid))
                    });
                    let mut canceled = pos
                        .map(|idx| guard.remove(idx))
                        .unwrap_or_else(|| json!({"orderId": 999, "clientOrderId": target_cid.unwrap_or_default(), "symbol": "SOLUSDC", "status": "CANCELED", "price": "100", "origQty": "1", "executedQty": "0", "side": "BUY", "positionSide": "LONG", "type": "LIMIT", "timeInForce": "GTX"}));
                    if let Some(cid) = canceled["clientOrderId"].as_str() {
                        st.canceled_ids.lock().unwrap().push(cid.to_string());
                    }
                    canceled["status"] = json!("CANCELED");
                    if let Some(oid) = canceled["orderId"].as_i64() {
                        st.canceled_orders.lock().unwrap().insert(oid, canceled.clone());
                    }
                    Json(canceled)
                },
            ),
        )
        .route(
            "/fapi/v1/batchOrders",
            delete(
                |State(st): State<DualLegExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    let order_ids: Vec<i64> = q
                        .get("orderIdList")
                        .and_then(|raw| serde_json::from_str(raw).ok())
                        .unwrap_or_default();
                    let mut guard = st.orders.lock().unwrap();
                    let mut canceled_items = Vec::with_capacity(order_ids.len());
                    for oid in order_ids {
                        if let Some(idx) = guard.iter().position(|o| o["orderId"].as_i64() == Some(oid)) {
                            let mut canceled = guard.remove(idx);
                            if let Some(cid) = canceled["clientOrderId"].as_str() {
                                st.canceled_ids.lock().unwrap().push(cid.to_string());
                            }
                            canceled["status"] = json!("CANCELED");
                            st.canceled_orders.lock().unwrap().insert(oid, canceled.clone());
                            canceled_items.push(canceled);
                        }
                    }
                    Json(Value::Array(canceled_items))
                },
            ),
        )
        .route(
            "/fapi/v2/positionRisk",
            get(|| async {
                Json(json!([
                    {"symbol": "SOLUSDC", "positionSide": "LONG", "positionAmt": "1", "entryPrice": "99", "markPrice": "100", "unRealizedProfit": "1", "liquidationPrice": "0", "leverage": "20"},
                    {"symbol": "SOLUSDC", "positionSide": "SHORT", "positionAmt": "-1", "entryPrice": "101", "markPrice": "100", "unRealizedProfit": "1", "liquidationPrice": "0", "leverage": "20"}
                ]))
            }),
        )
        .route(
            "/fapi/v2/account",
            get(|| async {
                Json(json!({
                    "totalWalletBalance": "10000", "totalMarginBalance": "10000",
                    "totalUnrealizedProfit": "2", "availableBalance": "9800",
                    "assets": [{"asset": "USDC", "walletBalance": "10000", "marginBalance": "10000", "availableBalance": "9800", "unrealizedProfit": "2"}]
                }))
            }),
        )
        .route(
            "/fapi/v1/ticker/24hr",
            get(|| async {
                Json(json!({"symbol": "SOLUSDC", "lastPrice": "100", "priceChange": "0", "priceChangePercent": "0", "highPrice": "101", "lowPrice": "99", "volume": "10"}))
            }),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let http_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();
    let (ws_gate_tx, mut ws_gate_rx) = mpsc::channel::<&'static str>(4);
    let ws_server = tokio::spawn(async move {
        let (sock, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
        while let Some(frame) = ws_gate_rx.recv().await {
            if ws.send(Message::Text(frame.to_string())).await.is_err() {
                break;
            }
        }
    });

    let db = Arc::new(Database::open(":memory:").unwrap());
    db.save_bot_status(BotStatus::Running).unwrap();
    let mut cfg_long = base_live_grid_config("st_sol_long", "SOLUSDC", GridDirection::Long);
    let cfg_short = base_live_grid_config("st_sol_short", "SOLUSDC", GridDirection::Short);
    cfg_long.strategies = vec![
        StrategyInstanceConfig::new_grid(
            "st_sol_long".into(),
            "SOLUSDC".into(),
            Some("SOL 多头".into()),
            cfg_long.grid,
        ),
        StrategyInstanceConfig::new_grid(
            "st_sol_short".into(),
            "SOLUSDC".into(),
            Some("SOL 空头".into()),
            cfg_short.grid,
        ),
    ];
    db.save_config(&cfg_long).unwrap();

    let commit = Arc::new(tokio::sync::Mutex::new(()));
    let account_cache = Arc::new(AccountCache::default());
    let position_cache = Arc::new(PositionCache::default());
    let market_cache = Arc::new(MarketCache::default());
    let shared_client = Arc::new(BinanceFuturesClient::with_base_url(&cfg_long.exchange, url));

    let long_state = AppState::new_for_pair(
        cfg_long.clone(),
        db.clone(),
        mpsc::channel(8).0,
        commit.clone(),
    );
    let short_state =
        AppState::new_for_pair(cfg_short.clone(), db.clone(), mpsc::channel(8).0, commit);
    *long_state.ticker.write().await = ticker("SOLUSDC", dec!(100));
    *short_state.ticker.write().await = ticker("SOLUSDC", dec!(100));
    let (tx_l, rx_l) = mpsc::channel(8);
    let (tx_s, rx_s) = mpsc::channel(8);
    drop((tx_l, tx_s));
    let (_, ticks_l) = broadcast::channel(4);
    let (_, ticks_s) = broadcast::channel(4);
    let mut long_engine = GridTradingEngine::new_with_caches(
        long_state,
        shared_client.clone(),
        rx_l,
        ticks_l,
        account_cache.clone(),
        position_cache.clone(),
        market_cache.clone(),
    );
    let mut short_engine = GridTradingEngine::new_with_caches(
        short_state,
        shared_client.clone(),
        rx_s,
        ticks_s,
        account_cache.clone(),
        position_cache.clone(),
        market_cache,
    );

    let keep_long = GridOrder {
        client_order_id: "gb_long_keep".into(),
        order_id: Some(101),
        symbol: "SOLUSDC".into(),
        side: OrderSide::Buy,
        price: dec!(99),
        quantity: dec!(1),
        amount_usdc: dec!(99),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        grid_level: -1,
        paired_client_order_id: None,
        is_take_profit: false,
        purpose: OrderPurpose::Grid,
        merge_sources: Vec::new(),
    };
    let keep_short = GridOrder {
        client_order_id: "gb_short_keep".into(),
        order_id: Some(202),
        symbol: "SOLUSDC".into(),
        side: OrderSide::Sell,
        price: dec!(101),
        quantity: dec!(1),
        amount_usdc: dec!(101),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        grid_level: 1,
        paired_client_order_id: None,
        is_take_profit: false,
        purpose: OrderPurpose::Grid,
        merge_sources: Vec::new(),
    };
    db.save_managed_order_for_strategy("st_sol_long", Some("LONG"), &keep_long)
        .unwrap();
    db.save_managed_order_for_strategy("st_sol_short", Some("SHORT"), &keep_short)
        .unwrap();
    long_engine
        .state
        .active_orders
        .write()
        .await
        .insert(keep_long.client_order_id.clone(), keep_long.clone());
    short_engine
        .state
        .active_orders
        .write()
        .await
        .insert(keep_short.client_order_id.clone(), keep_short.clone());

    // 1. Live order sync & orphan pruning isolate LONG vs SHORT legs cleanly.
    assert!(long_engine.sync_live_orders().await);
    let mut long_keys: Vec<_> = long_engine
        .state
        .active_orders
        .read()
        .await
        .keys()
        .cloned()
        .collect();
    long_keys.sort();
    assert_eq!(long_keys, vec!["gb_long_extra", "gb_long_keep"]);

    assert!(short_engine.sync_live_orders().await);
    let mut short_keys: Vec<_> = short_engine
        .state
        .active_orders
        .read()
        .await
        .keys()
        .cloned()
        .collect();
    short_keys.sort();
    assert_eq!(short_keys, vec!["gb_short_extra", "gb_short_keep"]);
    assert_eq!(
        state.canceled_ids.lock().unwrap().clone(),
        Vec::<String>::new()
    );
    // Cancel all on LONG only cancels LONG leg orders, leaving BOTH SHORT orders intact on exchange.
    assert!(long_engine.cancel_all_orders().await);
    let mut canceled = state.canceled_ids.lock().unwrap().clone();
    canceled.sort();
    assert_eq!(canceled, vec!["gb_long_extra", "gb_long_keep"]);
    let remaining_short: Vec<_> = state
        .orders
        .lock()
        .unwrap()
        .iter()
        .filter(|o| o["positionSide"] == "SHORT")
        .map(|o| o["clientOrderId"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(remaining_short, vec!["gb_short_keep", "gb_short_extra"]);

    // 2. UserDataHub routes by `ps`: LONG event wakes only long_rx, SHORT event wakes only short_rx.
    let hub = UserDataHub::with_options(
        account_cache,
        position_cache,
        format!("ws://{ws_addr}"),
        Duration::from_secs(60),
        Duration::from_secs(30),
        Duration::from_secs(10),
    );
    let (_ltx, lrx) = watch::channel(UserDataScope {
        client: shared_client.clone(),
        symbol: "SOLUSDC".into(),
        leg_scope: PositionLegScope::Long,
        is_paper: false,
    });
    let (_stx, srx) = watch::channel(UserDataScope {
        client: shared_client,
        symbol: "SOLUSDC".into(),
        leg_scope: PositionLegScope::Short,
        is_paper: false,
    });
    let (mut long_wake, long_task) = hub.register(lrx);
    let (mut short_wake, short_task) = hub.register(srx);
    // Wait for initial connection notification to flush on both slots.
    tokio::time::timeout(Duration::from_secs(3), async {
        long_wake.changed().await.unwrap();
        short_wake.changed().await.unwrap();
    })
    .await
    .unwrap();
    ws_gate_tx
        .send(r#"{"e":"ORDER_TRADE_UPDATE","E":1700000000100,"o":{"s":"SOLUSDC","ps":"SHORT","x":"TRADE","X":"FILLED"}}"#)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), short_wake.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!long_wake.has_changed().unwrap());
    ws_gate_tx
        .send(r#"{"e":"ORDER_TRADE_UPDATE","E":1700000000200,"o":{"s":"SOLUSDC","ps":"LONG","x":"TRADE","X":"FILLED"}}"#)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), long_wake.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!short_wake.has_changed().unwrap());
    long_task.abort();
    short_task.abort();

    // 3. DB evidence & hourly stats are isolated by strategy_id within the same symbol.
    let sample_resp: BinanceOrderResponse = serde_json::from_value(sample_order_json(
        "gb_disagree",
        301,
        "SOLUSDC",
        "BUY",
        "LONG",
        "100",
        "1",
    ))
    .unwrap();
    let mut conflicting = sample_resp.clone();
    conflicting.status = "CANCELED".into();
    db.save_terminal_order_disagreement_for_strategy(
        [1u8; 32],
        "st_sol_long",
        "SOLUSDC",
        "gb_disagree",
        &sample_resp,
        &conflicting,
    )
    .unwrap();
    assert_eq!(
        db.load_terminal_order_disagreements_for_strategy([1u8; 32], "st_sol_long", "SOLUSDC")
            .unwrap()
            .len(),
        1
    );
    assert!(db
        .load_terminal_order_disagreements_for_strategy([1u8; 32], "st_sol_short", "SOLUSDC")
        .unwrap()
        .is_empty());

    let now = Utc::now();
    let short_close_trade = TradeRecord {
        trade_id: "tr_short_only".into(),
        client_order_id: "gb_short_close".into(),
        symbol: "SOLUSDC".into(),
        strategy_id: Some("st_sol_short".into()),
        strategy_type: Some(StrategyType::Grid),
        position_side: Some("SHORT".into()),
        mode: TradingMode::Live,
        side: OrderSide::Buy,
        price: dec!(99),
        quantity: dec!(1),
        amount_usdc: dec!(99),
        realized_pnl: dec!(2),
        commission: dec!(0.05),
        pnl_verified: true,
        is_maker: true,
        timestamp: now,
        note: "short close".into(),
        commission_asset: Some("USDC".into()),
    };
    db.insert_trade(&short_close_trade).unwrap();
    let short_hourly = db
        .get_hourly_trade_stats_for_strategy("st_sol_short", TradingMode::Live, now)
        .unwrap();
    let long_hourly = db
        .get_hourly_trade_stats_for_strategy("st_sol_long", TradingMode::Live, now)
        .unwrap();
    assert_eq!(short_hourly.total_counts(), (1, 0));
    assert_eq!(short_hourly.realized_pnl, dec!(2));
    assert_eq!(long_hourly.total_counts(), (0, 0));
    assert_eq!(long_hourly.realized_pnl, Decimal::ZERO);

    ws_server.abort();
    http_server.abort();
}

#[test]
fn position_leg_scope_enforces_one_to_one_exclusivity() {
    let long_cfg = GridConfig::default();
    let short_cfg = GridConfig {
        direction: GridDirection::Short,
        ..Default::default()
    };

    // 1. Config validation rejects LONG+LONG and SHORT+SHORT on the same symbol, allows LONG+SHORT.
    let dup_long = AppConfig {
        strategies: vec![
            StrategyInstanceConfig::new_grid("st_1".into(), "SOLUSDC".into(), None, long_cfg),
            StrategyInstanceConfig::new_grid("st_2".into(), "SOLUSDC".into(), None, long_cfg),
        ],
        ..Default::default()
    };
    assert!(dup_long.validate().is_err());

    let dup_short = AppConfig {
        strategies: vec![
            StrategyInstanceConfig::new_grid("st_1".into(), "SOLUSDC".into(), None, short_cfg),
            StrategyInstanceConfig::new_grid("st_2".into(), "SOLUSDC".into(), None, short_cfg),
        ],
        ..Default::default()
    };
    assert!(dup_short.validate().is_err());

    let paired = AppConfig {
        strategies: vec![
            StrategyInstanceConfig::new_grid(
                "st_long".into(),
                "SOLUSDC".into(),
                Some("SOL多".into()),
                long_cfg,
            ),
            StrategyInstanceConfig::new_grid(
                "st_short".into(),
                "SOLUSDC".into(),
                Some("SOL空".into()),
                short_cfg,
            ),
        ],
        ..Default::default()
    };
    assert!(paired.validate().is_ok());

    // 2. Both conflicts with Long and Short at PositionLegScope level.
    assert!(PositionLegScope::Both.conflicts_with(PositionLegScope::Long));
    assert!(PositionLegScope::Both.conflicts_with(PositionLegScope::Short));
    assert!(PositionLegScope::Long.conflicts_with(PositionLegScope::Both));
    assert!(PositionLegScope::Short.conflicts_with(PositionLegScope::Both));
    assert!(!PositionLegScope::Long.conflicts_with(PositionLegScope::Short));

    // 3. Database leg availability & add_strategy_config reject conflicts and Both, allow free Short.
    let db = Database::open(":memory:").unwrap();
    let mut initial = base_live_grid_config("st_long", "SOLUSDC", GridDirection::Long);
    initial.strategies = vec![StrategyInstanceConfig::new_grid(
        "st_long".into(),
        "SOLUSDC".into(),
        Some("SOL多".into()),
        initial.grid,
    )];
    db.save_config(&initial).unwrap();

    assert!(db
        .check_strategy_leg_available(None, "SOLUSDC", PositionLegScope::Long)
        .is_err());
    assert!(db
        .check_strategy_leg_available(None, "SOLUSDC", PositionLegScope::Both)
        .is_err());
    assert!(db
        .check_strategy_leg_available(Some("st_long"), "SOLUSDC", PositionLegScope::Long)
        .is_ok());
    assert!(db
        .check_strategy_leg_available(None, "SOLUSDC", PositionLegScope::Short)
        .is_ok());

    let mut second_long = initial.clone();
    second_long.strategy_id = Some("st_long_2".into());
    assert!(db.add_strategy_config(&second_long, true).is_err());

    let second_short = base_live_grid_config("st_short", "SOLUSDC", GridDirection::Short);
    let (added_id, _) = db.add_strategy_config(&second_short, false).unwrap();
    assert_eq!(
        added_id,
        crate::config::legacy_grid_strategy_id("SOLUSDC", GridDirection::Short)
    );
}

#[tokio::test]
async fn reverse_trade_blocks_occupied_leg_and_live_updates_scope_without_reduce_only() {
    // Part A: occupied target leg on same symbol blocks reverse_trade cleanly.
    let db = Arc::new(Database::open(":memory:").unwrap());
    let long_cfg = base_live_grid_config("st_long", "SOLUSDC", GridDirection::Long);
    let short_cfg = base_live_grid_config("st_short", "SOLUSDC", GridDirection::Short);
    let mut app_cfg = long_cfg.clone();
    app_cfg.exchange.api_key.clear();
    app_cfg.exchange.api_secret.clear();
    app_cfg.strategies = vec![
        StrategyInstanceConfig::new_grid(
            "st_long".into(),
            "SOLUSDC".into(),
            Some("SOL多".into()),
            app_cfg.grid,
        ),
        StrategyInstanceConfig::new_grid(
            "st_short".into(),
            "SOLUSDC".into(),
            Some("SOL空".into()),
            short_cfg.grid,
        ),
    ];
    db.save_config(&app_cfg).unwrap();
    db.save_strategy_runtime_status(
        "st_long",
        "SOLUSDC",
        TradingMode::Paper,
        BotStatus::Running,
        false,
    )
    .unwrap();
    let (tx, rx) = mpsc::channel(8);
    let (_, ticks) = broadcast::channel(4);
    let mut paper_long = AppConfig {
        strategy_id: Some("st_long".into()),
        ..Default::default()
    };
    paper_long.exchange.symbol = "SOLUSDC".into();
    paper_long.grid.direction = GridDirection::Long;
    let state = AppState::new(paper_long.clone(), db.clone(), tx);
    *state.ticker.write().await = ticker("SOLUSDC", dec!(100));
    *state.rules.write().await = sample_rules();
    let mut blocked_engine = GridTradingEngine::new(
        state,
        Arc::new(BinanceFuturesClient::new(&paper_long.exchange)),
        rx,
        ticks,
    );
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    blocked_engine
        .handle_reverse_action(TradingMode::Paper, GridDirection::Long, reply_tx)
        .await;
    let err = reply_rx.await.unwrap().unwrap_err();
    assert!(err.contains("占用") || err.contains("反向"));
    assert_eq!(
        blocked_engine.state.config.read().await.grid.direction,
        GridDirection::Long
    );

    // Part B: live reverse when target leg is free closes LONG and opens SHORT without reduceOnly,
    // and updates user_data_scope_tx to PositionLegScope::Short.
    #[derive(Clone, Default)]
    struct LiveReverseMock {
        posts: Arc<Mutex<Vec<HashMap<String, String>>>>,
        pos_amt: Arc<Mutex<Decimal>>,
        orders: Arc<Mutex<HashMap<String, Value>>>,
    }
    let mock = LiveReverseMock {
        pos_amt: Arc::new(Mutex::new(dec!(1))),
        ..Default::default()
    };
    let app = Router::new()
        .route(
            "/fapi/v1/positionSide/dual",
            get(|| async { Json(json!({"dualSidePosition": true})) }),
        )
        .route(
            "/fapi/v1/time",
            get(|| async { Json(json!({"serverTime": Utc::now().timestamp_millis()})) }),
        )
        .route(
            "/fapi/v1/exchangeInfo",
            get(|| async {
                Json(json!({"symbols": [{
                    "symbol": "SOLUSDC", "status": "TRADING", "contractType": "PERPETUAL",
                    "pricePrecision": 2, "quantityPrecision": 2,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100000", "tickSize": "0.01"},
                        {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100000", "stepSize": "0.01"},
                        {"filterType": "MARKET_LOT_SIZE", "minQty": "0.01", "maxQty": "1000", "stepSize": "0.01"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"}
                    ]
                }]}))
            }),
        )
        .route(
            "/fapi/v1/openOrders",
            get(|| async { Json(json!([])) }),
        )
        .route(
            "/fapi/v1/order",
            post(
                |State(m): State<LiveReverseMock>, Query(mut form): Query<HashMap<String, String>>, body: String| async move {
                    if !body.is_empty() {
                        form.extend(url::form_urlencoded::parse(body.as_bytes()).into_owned());
                    }
                let cid = form.get("newClientOrderId").cloned().unwrap_or_default();
                let side = form.get("side").cloned().unwrap_or_default();
                let ps = form.get("positionSide").cloned().unwrap_or_default();
                let qty: Decimal = form.get("quantity").and_then(|q| q.parse().ok()).unwrap_or(dec!(1));
                m.posts.lock().unwrap().push(form);
                {
                    let mut pos = m.pos_amt.lock().unwrap();
                    if ps == "LONG" {
                        *pos = Decimal::ZERO;
                    } else {
                        *pos = -qty;
                    }
                }
                let oid = if ps == "LONG" { 501 } else { 502 };
                let resp = json!({
                    "orderId": oid, "clientOrderId": cid, "symbol": "SOLUSDC",
                    "status": "FILLED", "price": "0", "avgPrice": "100",
                    "origQty": qty.to_string(), "executedQty": qty.to_string(),
                    "side": side, "positionSide": ps, "type": "MARKET", "timeInForce": "GTC",
                    "updateTime": Utc::now().timestamp_millis()
                });
                m.orders.lock().unwrap().insert(cid, resp.clone());
                Json(resp)
            }),
        )
        .route(
            "/fapi/v2/positionRisk",
            get(|State(m): State<LiveReverseMock>| async move {
                let amt = *m.pos_amt.lock().unwrap();
                let (l, s) = if amt >= Decimal::ZERO {
                    (amt, Decimal::ZERO)
                } else {
                    (Decimal::ZERO, amt)
                };
                Json(json!([
                    {"symbol": "SOLUSDC", "positionSide": "LONG", "positionAmt": l.to_string(), "entryPrice": "100", "markPrice": "100", "unRealizedProfit": "0", "liquidationPrice": "0", "leverage": "20"},
                    {"symbol": "SOLUSDC", "positionSide": "SHORT", "positionAmt": s.to_string(), "entryPrice": "100", "markPrice": "100", "unRealizedProfit": "0", "liquidationPrice": "0", "leverage": "20"}
                ]))
            }),
        )
        .route(
            "/fapi/v2/account",
            get(|| async {
                Json(json!({
                    "totalWalletBalance": "10000", "totalMarginBalance": "10000",
                    "totalUnrealizedProfit": "0", "availableBalance": "9900",
                    "assets": [{"asset": "USDC", "walletBalance": "10000", "marginBalance": "10000", "availableBalance": "9900", "unrealizedProfit": "0"}]
                }))
            }),
        )
        .route(
            "/fapi/v1/userTrades",
            get(|| async { Json(json!([])) }),
        )
        .with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let live_db = Arc::new(Database::open(":memory:").unwrap());
    let mut live_cfg = base_live_grid_config("st_rev_live", "SOLUSDC", GridDirection::Long);
    live_cfg.strategies = vec![StrategyInstanceConfig::new_grid(
        "st_rev_live".into(),
        "SOLUSDC".into(),
        Some("SOL反转".into()),
        live_cfg.grid,
    )];
    live_db.save_config(&live_cfg).unwrap();
    live_db
        .save_strategy_runtime_status(
            "st_rev_live",
            "SOLUSDC",
            TradingMode::Live,
            BotStatus::Running,
            false,
        )
        .unwrap();
    let client = Arc::new(BinanceFuturesClient::with_base_url(&live_cfg.exchange, url));
    let (tx, rx) = mpsc::channel(8);
    let (_, ticks) = broadcast::channel(4);
    let live_state = AppState::new(live_cfg.clone(), live_db.clone(), tx);
    *live_state.ticker.write().await = ticker("SOLUSDC", dec!(100));
    *live_state.rules.write().await = sample_rules();
    live_state.position.write().await.size = dec!(1);
    let (scope_tx, scope_rx) = watch::channel(UserDataScope {
        client: client.clone(),
        symbol: "SOLUSDC".into(),
        leg_scope: PositionLegScope::Long,
        is_paper: false,
    });
    let (_wake_tx, wake_rx) = watch::channel(0u64);
    let mut live_engine = GridTradingEngine::new(live_state, client, rx, ticks);
    live_engine.set_user_data_channels(scope_tx, wake_rx);

    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    live_engine
        .handle_reverse_action(TradingMode::Live, GridDirection::Long, reply_tx)
        .await;
    reply_rx
        .await
        .unwrap()
        .expect("live reverse should succeed");

    {
        let posts = mock.posts.lock().unwrap();
        assert!(posts.len() >= 2);
        assert_eq!(posts[0].get("type").map(String::as_str), Some("MARKET"));
        assert_eq!(posts[0].get("side").map(String::as_str), Some("SELL"));
        assert_eq!(
            posts[0].get("positionSide").map(String::as_str),
            Some("LONG")
        );
        assert_eq!(posts[1].get("type").map(String::as_str), Some("MARKET"));
        assert_eq!(posts[1].get("side").map(String::as_str), Some("SELL"));
        assert_eq!(
            posts[1].get("positionSide").map(String::as_str),
            Some("SHORT")
        );
        assert!(posts.iter().all(|p| !p.contains_key("reduceOnly")));
    }
    assert_eq!(
        live_engine.state.config.read().await.grid.direction,
        GridDirection::Short
    );
    assert_eq!(scope_rx.borrow().leg_scope, PositionLegScope::Short);

    server.abort();
}

#[tokio::test]
async fn restart_position_side_mismatch_triggers_identity_conflict_and_blocks_reconciliation() {
    let mismatch_order = sample_order_json(
        "gb_leg_mismatch",
        700,
        "SOLUSDC",
        "BUY",
        "SHORT",
        "100",
        "1",
    );
    let open_payload = json!([mismatch_order]);
    let app = Router::new()
        .route(
            "/fapi/v1/positionSide/dual",
            get(|| async { Json(json!({"dualSidePosition": true})) }),
        )
        .route(
            "/fapi/v1/openOrders",
            get(move || async move { Json(open_payload.clone()) }),
        )
        .route(
            "/fapi/v1/order",
            get(move || async move { Json(mismatch_order.clone()) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let db = Arc::new(Database::open(":memory:").unwrap());
    let cfg = base_live_grid_config("st_sol_long_id", "SOLUSDC", GridDirection::Long);
    let managed = GridOrder {
        client_order_id: "gb_leg_mismatch".into(),
        order_id: Some(700),
        symbol: "SOLUSDC".into(),
        side: OrderSide::Buy,
        price: dec!(100),
        quantity: dec!(1),
        amount_usdc: dec!(100),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        grid_level: -1,
        paired_client_order_id: None,
        is_take_profit: false,
        purpose: OrderPurpose::Grid,
        merge_sources: Vec::new(),
    };
    db.save_managed_order_for_strategy("st_sol_long_id", Some("LONG"), &managed)
        .unwrap();

    let (tx, rx) = mpsc::channel(8);
    let (_, ticks) = broadcast::channel(4);
    let state = AppState::new(cfg.clone(), db.clone(), tx);
    let client = Arc::new(BinanceFuturesClient::with_base_url(&cfg.exchange, url));
    let mut restarted = GridTradingEngine::new(state, client.clone(), rx, ticks);
    let restored = db
        .load_managed_orders_for_strategy("st_sol_long_id")
        .unwrap();
    restarted.insert_restored_managed_orders(restored).await;

    assert!(!restarted.sync_live_orders().await);
    assert!(restarted.reconciliation_blocked);
    let obs = db
        .load_identity_observations_for_strategy(
            client.account_identity_key(),
            "st_sol_long_id",
            "SOLUSDC",
        )
        .unwrap();
    assert!(!obs.is_empty());

    server.abort();
}

#[tokio::test]
async fn both_leg_scope_dual_nonzero_pauses_and_alerts_telegram_and_ntfy() {
    let (alert_url, telegram_msgs, ntfy_msgs, alert_server) = setup_alert_sink().await;
    let exchange_app = Router::new()
        .route(
            "/fapi/v1/positionSide/dual",
            get(|| async { Json(json!({"dualSidePosition": true})) }),
        )
        .route(
            "/fapi/v2/positionRisk",
            get(|| async {
                Json(json!([
                    {"symbol": "SOLUSDC", "positionSide": "LONG", "positionAmt": "1.5", "entryPrice": "100", "markPrice": "100", "unRealizedProfit": "0", "liquidationPrice": "0", "leverage": "20"},
                    {"symbol": "SOLUSDC", "positionSide": "SHORT", "positionAmt": "-0.5", "entryPrice": "100", "markPrice": "100", "unRealizedProfit": "0", "liquidationPrice": "0", "leverage": "20"}
                ]))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let exchange_url = format!("http://{}", listener.local_addr().unwrap());
    let exchange_server =
        tokio::spawn(async move { axum::serve(listener, exchange_app).await.unwrap() });

    let db = Arc::new(Database::open(":memory:").unwrap());
    db.save_bot_status(BotStatus::Running).unwrap();
    let mut cfg = base_live_grid_config("st_sol_both", "SOLUSDC", GridDirection::Long);
    cfg.telegram.enabled = true;
    cfg.telegram.bot_token = "123456:ABCDEF-token".into();
    cfg.telegram.chat_id = "10001".into();
    cfg.ntfy.enabled = true;
    cfg.ntfy.server_url = alert_url.clone();
    cfg.ntfy.topic = "phase1b-topic".into();

    let (tx, rx) = mpsc::channel(8);
    let (_, ticks) = broadcast::channel(4);
    let mut state = AppState::new(cfg.clone(), db.clone(), tx);
    Arc::get_mut(&mut state)
        .unwrap()
        .override_telegram_notifier(TelegramNotifier::with_base_url(
            crate::exchange::client::shared_http_client(),
            alert_url,
        ));
    let client = Arc::new(BinanceFuturesClient::with_base_url(
        &cfg.exchange,
        exchange_url,
    ));
    let engine = GridTradingEngine::new(state, client, rx, ticks);

    let err = engine
        .core
        .sync_leg_position(&engine.client, "SOLUSDC", PositionLegScope::Both, false)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::strategy::core::LegSyncFailure::DualLegAnomaly
    ));
    assert_eq!(*engine.state.status.read().await, BotStatus::Paused);
    assert_eq!(db.load_bot_status().unwrap(), Some(BotStatus::Paused));
    wait_for_alerts(&telegram_msgs, &ntfy_msgs).await;

    let tg_text = telegram_msgs.lock().unwrap()[0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    let ntfy_text = ntfy_msgs.lock().unwrap()[0].clone();
    assert!(tg_text.contains("双向异常持仓"), "tg_text={tg_text}");
    assert!(tg_text.contains("SOLUSDC"), "tg_text={tg_text}");
    assert!(ntfy_text.contains("多头腿持仓"), "ntfy_text={ntfy_text}");
    assert!(ntfy_text.contains("空头腿持仓"), "ntfy_text={ntfy_text}");

    alert_server.abort();
    exchange_server.abort();
}

#[tokio::test]
async fn global_position_limit_sums_same_symbol_long_and_short_gross() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let commit = Arc::new(tokio::sync::Mutex::new(()));
    let mut long_cfg = base_live_grid_config("st_gl_long", "SOLUSDC", GridDirection::Long);
    let mut short_cfg = base_live_grid_config("st_gl_short", "SOLUSDC", GridDirection::Short);
    long_cfg.global_max_position_notional = Some(dec!(350));
    short_cfg.global_max_position_notional = Some(dec!(350));

    let long_state =
        AppState::new_for_pair(long_cfg, db.clone(), mpsc::channel(8).0, commit.clone());
    let short_state = AppState::new_for_pair(short_cfg, db, mpsc::channel(8).0, commit);

    for (state, size) in [(&long_state, dec!(2)), (&short_state, dec!(-2))] {
        *state.ticker.write().await = ticker("SOLUSDC", dec!(100));
        let mut pos = state.position.write().await;
        pos.size = size;
        pos.mark_price = dec!(100);
        pos.update_time = Some(Utc::now());
        state
            .global_position_initialized
            .store(true, Ordering::SeqCst);
        state.global_position_ready.store(true, Ordering::SeqCst);
    }

    let global =
        crate::server::state::GlobalPositionLimit::new(Arc::new(tokio::sync::RwLock::new(vec![
            long_state.clone(),
            short_state.clone(),
        ])));
    global.membership_ready.store(true, Ordering::SeqCst);
    let _ = long_state
        .global_position_limit
        .set(Arc::downgrade(&global));
    let _ = short_state
        .global_position_limit
        .set(Arc::downgrade(&global));

    // +2 * 100 + |-2| * 100 = 400 > 350 -> blocked (never netted to 0).
    assert!(global.check().await);

    long_state.config.write().await.global_max_position_notional = Some(dec!(450));
    short_state
        .config
        .write()
        .await
        .global_max_position_notional = Some(dec!(450));
    assert!(!global.check().await);
}

#[tokio::test]
async fn paper_ledger_same_symbol_long_short_isolated_positions_and_shared_wallet() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let commit = Arc::new(tokio::sync::Mutex::new(()));

    let mut long_cfg = AppConfig {
        strategy_id: Some("st_paper_long".into()),
        ..Default::default()
    };
    long_cfg.exchange.symbol = "SOLUSDC".into();
    long_cfg.grid.direction = GridDirection::Long;
    let mut short_cfg = AppConfig {
        strategy_id: Some("st_paper_short".into()),
        ..Default::default()
    };
    short_cfg.exchange.symbol = "SOLUSDC".into();
    short_cfg.grid.direction = GridDirection::Short;

    let make_engine = |cfg: AppConfig| {
        let db = db.clone();
        let commit = commit.clone();
        async move {
            let (tx, rx) = mpsc::channel(8);
            let (_, ticks) = broadcast::channel(4);
            let state = AppState::new_for_pair(cfg.clone(), db, tx, commit);
            *state.ticker.write().await = ticker("SOLUSDC", dec!(100));
            GridTradingEngine::new(
                state,
                Arc::new(BinanceFuturesClient::new(&cfg.exchange)),
                rx,
                ticks,
            )
        }
    };
    let mut long_engine = make_engine(long_cfg.clone()).await;
    let mut short_engine = make_engine(short_cfg.clone()).await;

    let make_order = |id: &str, side: OrderSide, price: Decimal, qty: Decimal| GridOrder {
        client_order_id: id.into(),
        order_id: None,
        symbol: "SOLUSDC".into(),
        side,
        price,
        quantity: qty,
        amount_usdc: price * qty,
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        grid_level: 0,
        paired_client_order_id: None,
        is_take_profit: false,
        purpose: OrderPurpose::Grid,
        merge_sources: Vec::new(),
    };

    let mut long_open = make_order("paper-l1", OrderSide::Buy, dec!(100), dec!(1));
    let mut short_open = make_order("paper-s1", OrderSide::Sell, dec!(100), dec!(2));
    assert!(long_engine.on_order_filled(&mut long_open).await);
    assert!(short_engine.on_order_filled(&mut short_open).await);

    let mut long_close = make_order("paper-l2", OrderSide::Sell, dec!(110), dec!(1));
    assert!(long_engine.on_order_filled(&mut long_close).await);

    long_engine
        .handle_ticker_update(ticker("SOLUSDC", dec!(105)))
        .await;
    short_engine
        .handle_ticker_update(ticker("SOLUSDC", dec!(105)))
        .await;

    let long_snap = long_engine.state.snapshot().await;
    let short_snap = short_engine.state.snapshot().await;

    // Independent leg positions (long closed -> 0, short open -> -2).
    assert_eq!(long_snap.position.size, Decimal::ZERO);
    assert_eq!(short_snap.position.size, dec!(-2));

    // Isolated per-strategy stats & recent trades.
    assert_eq!(long_snap.stats.total_trades, 2);
    assert_eq!(short_snap.stats.total_trades, 1);
    assert_eq!(long_snap.recent_trades.len(), 2);
    assert_eq!(short_snap.recent_trades.len(), 1);
    assert_eq!(long_snap.stats.total_realized_pnl, dec!(10));
    assert_eq!(short_snap.stats.total_realized_pnl, Decimal::ZERO);

    // Shared wallet pool: both views see identical total_wallet_balance (= 10000 + long realized - fees)
    // and available_balance deducts short's margin & unrealized PnL.
    assert_eq!(
        long_snap.account.total_wallet_balance,
        short_snap.account.total_wallet_balance
    );
    assert!(long_snap.account.total_wallet_balance > dec!(10000));
    assert!(short_snap.account.available_balance < short_snap.account.total_wallet_balance);

    // Survive restart / DB reload under same strategy_ids.
    let reloaded_long = make_engine(long_cfg).await;
    let reloaded_short = make_engine(short_cfg).await;
    assert_eq!(
        reloaded_long.state.position.read().await.size,
        Decimal::ZERO
    );
    assert_eq!(reloaded_short.state.position.read().await.size, dec!(-2));
    assert_eq!(
        reloaded_long
            .state
            .snapshot()
            .await
            .account
            .total_wallet_balance,
        long_snap.account.total_wallet_balance
    );
    assert_eq!(
        reloaded_short
            .state
            .snapshot()
            .await
            .account
            .total_wallet_balance,
        short_snap.account.total_wallet_balance
    );
}
