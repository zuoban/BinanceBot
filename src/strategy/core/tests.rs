use super::*;
use crate::config::AppConfig;
use crate::db::Database;
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::{BinanceFuturesClient, NewStopMarketRequest};
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::server::AppState;
use crate::types::{BotStatus, OrderSide};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::post,
    Json, Router,
};
use rust_decimal_macros::dec;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tokio::sync::mpsc;

#[test]
fn paper_stop_order_evaluates_long_and_short_mark_triggers() {
    let long_stop = PaperStopOrder {
        client_algo_id: "msl_l".into(),
        symbol: "SOLUSDC".into(),
        close_side: OrderSide::Sell,
        position_side: "LONG".into(),
        trigger_price: dec!(95),
        quantity: Some(dec!(1)),
    };
    assert!(!long_stop.is_triggered(dec!(96)));
    assert!(long_stop.is_triggered(dec!(95)));
    assert!(long_stop.is_triggered(dec!(94.5)));

    let short_stop = PaperStopOrder {
        client_algo_id: "msl_s".into(),
        symbol: "SOLUSDC".into(),
        close_side: OrderSide::Buy,
        position_side: "SHORT".into(),
        trigger_price: dec!(105),
        quantity: None,
    };
    assert!(!short_stop.is_triggered(dec!(104)));
    assert!(short_stop.is_triggered(dec!(105)));
    assert!(short_stop.is_triggered(dec!(106)));
}

#[tokio::test]
async fn stop_market_with_fallback_executes_market_close_on_2021_and_pre_breach() {
    #[derive(Clone, Default)]
    struct MockExchange {
        reject_2021: Arc<AtomicBool>,
        cancel_fails_triggered: Arc<AtomicBool>,
        market_posts: Arc<Mutex<Vec<HashMap<String, String>>>>,
        algo_deletes: Arc<Mutex<Vec<i64>>>,
    }

    let mock = MockExchange::default();
    let app = Router::new()
        .route(
            "/fapi/v1/algoOrder",
            post(
                |State(m): State<MockExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    if m.reject_2021.load(Ordering::SeqCst) {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"code": -2021, "msg": "Order would immediately trigger."})),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "algoId": 777,
                            "clientAlgoId": q.get("clientAlgoId").cloned().unwrap_or_default(),
                            "symbol": "SOLUSDC",
                            "side": q.get("side").cloned().unwrap_or_default(),
                            "positionSide": q.get("positionSide").cloned(),
                            "algoStatus": "NEW",
                            "orderType": "STOP_MARKET",
                            "triggerPrice": q.get("triggerPrice").cloned().unwrap_or_default(),
                            "closePosition": true,
                            "workingType": "MARK_PRICE"
                        })),
                    )
                },
            )
            .delete(
                |State(m): State<MockExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    if m.cancel_fails_triggered.load(Ordering::SeqCst) {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"code": -2011, "msg": "Unknown order sent."})),
                        );
                    }
                    let id = q.get("algoId").and_then(|s| s.parse().ok()).unwrap_or(0);
                    m.algo_deletes.lock().unwrap().push(id);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "algoId": id,
                            "clientAlgoId": "old_sl",
                            "symbol": "SOLUSDC",
                            "side": "SELL",
                            "positionSide": "LONG",
                            "algoStatus": "CANCELED",
                            "orderType": "STOP_MARKET",
                            "triggerPrice": "94",
                            "closePosition": true
                        })),
                    )
                },
            )
            .get(
                |Query(q): Query<HashMap<String, String>>| async move {
                    let id = q.get("algoId").and_then(|s| s.parse().ok()).unwrap_or(0);
                    Json(json!({
                        "algoId": id,
                        "clientAlgoId": "old_sl",
                        "symbol": "SOLUSDC",
                        "side": "SELL",
                        "positionSide": "LONG",
                        "algoStatus": "TRIGGERED",
                        "actualOrderId": "889",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": "94",
                        "closePosition": true
                    }))
                },
            ),
        )
        .route(
            "/fapi/v1/order",
            post(
                |State(m): State<MockExchange>, Query(q): Query<HashMap<String, String>>| async move {
                    let cid = q.get("newClientOrderId").cloned().unwrap_or_default();
                    let side = q.get("side").cloned().unwrap_or_default();
                    let ps = q.get("positionSide").cloned().unwrap_or_default();
                    let qty = q.get("quantity").cloned().unwrap_or_default();
                    m.market_posts.lock().unwrap().push(q);
                    Json(json!({
                        "orderId": 888,
                        "clientOrderId": cid,
                        "symbol": "SOLUSDC",
                        "status": "FILLED",
                        "price": "0",
                        "avgPrice": "94.5",
                        "origQty": qty,
                        "executedQty": qty,
                        "side": side,
                        "positionSide": ps,
                        "type": "MARKET",
                        "timeInForce": "GTC"
                    }))
                },
            ).get(|Query(query): Query<HashMap<String, String>>| async move {
                assert_eq!(query.get("orderId").map(String::as_str), Some("889"));
                Json(json!({
                    "orderId": 889, "clientOrderId": "stop_child", "symbol": "SOLUSDC",
                    "status": "FILLED", "price": "0", "avgPrice": "94.5", "origQty": "1",
                    "executedQty": "1", "side": "SELL", "positionSide": "LONG", "type": "MARKET", "timeInForce": "GTC"
                }))
            }),
        )
        .with_state(mock.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let db = Arc::new(Database::open(":memory:").unwrap());
    db.save_bot_status(BotStatus::Running).unwrap();
    let mut cfg = AppConfig::default();
    cfg.exchange.symbol = "SOLUSDC".into();
    cfg.exchange.api_key = "core-key".into();
    cfg.exchange.api_secret = "core-secret".into();
    let state = AppState::new(cfg.clone(), db, mpsc::channel(4).0);
    let client = BinanceFuturesClient::with_base_url(&cfg.exchange, url);
    let ctx = ExecutionContext::new(
        state,
        Arc::new(AccountCache::default()),
        Arc::new(PositionCache::default()),
        Arc::new(MarketCache::default()),
    );

    // 1. Replace old stop order with new one cleanly.
    let placed = ctx
        .replace_stop_market_with_fallback(
            &client,
            Some(555),
            None,
            NewStopMarketRequest {
                symbol: "SOLUSDC",
                side: "SELL",
                position_side: "LONG",
                trigger_price: "95",
                quantity: None,
                close_position: true,
                client_algo_id: "msl_new_1",
                working_type: "MARK_PRICE",
            },
            dec!(95),
            dec!(100),
            "1.00",
            "msl_mkt_1",
        )
        .await;
    assert!(matches!(placed, StopMarketOutcome::Placed(ref a) if a.algo_id == 777));
    assert_eq!(mock.algo_deletes.lock().unwrap().clone(), vec![555]);

    // 2. Exchange -2021 triggers immediate MARKET close without reduceOnly.
    mock.reject_2021.store(true, Ordering::SeqCst);
    let fallback_2021 = ctx
        .place_stop_market_with_fallback(
            &client,
            NewStopMarketRequest {
                symbol: "SOLUSDC",
                side: "SELL",
                position_side: "LONG",
                trigger_price: "95",
                quantity: None,
                close_position: true,
                client_algo_id: "msl_new_2",
                working_type: "MARK_PRICE",
            },
            dec!(95),
            dec!(96),
            "1.50",
            "msl_mkt_2",
        )
        .await;
    assert!(
        matches!(fallback_2021, StopMarketOutcome::ImmediateMarketClosed(ref o) if o.order_id == 888)
    );

    // 3. Pre-breached mark_price (94 <= 95) skips STOP_MARKET and executes MARKET directly.
    let pre_breach = ctx
        .place_stop_market_with_fallback(
            &client,
            NewStopMarketRequest {
                symbol: "SOLUSDC",
                side: "SELL",
                position_side: "LONG",
                trigger_price: "95",
                quantity: None,
                close_position: true,
                client_algo_id: "msl_new_3",
                working_type: "MARK_PRICE",
            },
            dec!(95),
            dec!(94),
            "2.00",
            "msl_mkt_3",
        )
        .await;
    assert!(matches!(
        pre_breach,
        StopMarketOutcome::ImmediateMarketClosed(_)
    ));
    let posts = mock.market_posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 2);
    assert!(posts.iter().all(|p| {
        p.get("positionSide").map(String::as_str) == Some("LONG")
            && p.get("side").map(String::as_str) == Some("SELL")
            && !p.contains_key("reduceOnly")
    }));

    // 4. Cancel failure when old stop was already TRIGGERED returns AlreadyTriggered.
    mock.cancel_fails_triggered.store(true, Ordering::SeqCst);
    let already = ctx
        .replace_stop_market_with_fallback(
            &client,
            Some(556),
            None,
            NewStopMarketRequest {
                symbol: "SOLUSDC",
                side: "SELL",
                position_side: "LONG",
                trigger_price: "95",
                quantity: None,
                close_position: true,
                client_algo_id: "msl_new_4",
                working_type: "MARK_PRICE",
            },
            dec!(95),
            dec!(100),
            "1.00",
            "msl_mkt_4",
        )
        .await;
    let StopMarketOutcome::AlreadyTriggered(mut algo) = already else {
        panic!("expected triggered stop");
    };
    assert_eq!(algo.algo_id, 556);
    let fill = ctx
        .triggered_stop_fill(&client, "SOLUSDC", &algo, "LONG", "SELL")
        .await
        .unwrap();
    assert_eq!(fill.order_id, 889);
    assert_eq!(fill.client_order_id, "stop_child");
    algo.actual_order_id = None;
    assert!(ctx
        .triggered_stop_fill(&client, "SOLUSDC", &algo, "LONG", "SELL")
        .await
        .is_err());

    // 5. Invalid close side returns Failed with message.
    let invalid_side = ctx
        .place_stop_market_with_fallback(
            &client,
            NewStopMarketRequest {
                symbol: "SOLUSDC",
                side: "HOLD",
                position_side: "LONG",
                trigger_price: "95",
                quantity: None,
                close_position: true,
                client_algo_id: "msl_bad_side",
                working_type: "MARK_PRICE",
            },
            dec!(95),
            dec!(100),
            "1.00",
            "msl_mkt_5",
        )
        .await;
    assert!(matches!(invalid_side, StopMarketOutcome::Failed(msg) if !msg.is_empty()));

    server.abort();
}
