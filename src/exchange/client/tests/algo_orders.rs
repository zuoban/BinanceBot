use super::*;
use crate::config::PositionLegScope;
use axum::{
    extract::Query,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use rust_decimal_macros::dec;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn algo_stop_market_endpoints_enforce_hedge_semantics_and_error_mapping() {
    #[derive(Clone, Default)]
    struct MockAlgoExchange {
        last_post_params: Arc<Mutex<Vec<HashMap<String, String>>>>,
        orders: Arc<Mutex<HashMap<i64, Value>>>,
        trigger_2021: Arc<std::sync::atomic::AtomicBool>,
    }

    let state = MockAlgoExchange::default();
    let app = Router::new()
        .route(
            "/fapi/v1/algoOrder",
            post(
                |axum::extract::State(st): axum::extract::State<MockAlgoExchange>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    if st.trigger_2021.load(std::sync::atomic::Ordering::SeqCst) {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"code": -2021, "msg": "Order would immediately trigger."})),
                        );
                    }
                    st.last_post_params.lock().unwrap().push(params.clone());
                    let algo_id = 9001i64;
                    let resp = json!({
                        "algoId": algo_id,
                        "clientAlgoId": params.get("clientAlgoId").cloned().unwrap_or_default(),
                        "symbol": params.get("symbol").cloned().unwrap_or_default(),
                        "side": params.get("side").cloned().unwrap_or_default(),
                        "positionSide": params.get("positionSide").cloned(),
                        "algoStatus": "NEW",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": params.get("triggerPrice").cloned().unwrap_or_default(),
                        "quantity": params.get("quantity").cloned().unwrap_or_else(|| "0".into()),
                        "closePosition": params.get("closePosition").is_some_and(|v| v == "true"),
                        "workingType": params.get("workingType").cloned().unwrap_or_else(|| "MARK_PRICE".into()),
                        "updateTime": 1_700_000_000_000i64
                    });
                    st.orders.lock().unwrap().insert(algo_id, resp.clone());
                    (StatusCode::OK, Json(resp))
                },
            )
            .get(
                |axum::extract::State(st): axum::extract::State<MockAlgoExchange>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    let target_id = params.get("algoId").and_then(|s| s.parse::<i64>().ok());
                    if let Some(found) = target_id.and_then(|id| st.orders.lock().unwrap().get(&id).cloned()) {
                        return (StatusCode::OK, Json(found));
                    }
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"code": -2013, "msg": "Order does not exist."})),
                    )
                },
            )
            .delete(
                |axum::extract::State(st): axum::extract::State<MockAlgoExchange>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    let target_id = params
                        .get("algoId")
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(9001);
                    let mut canceled = st
                        .orders
                        .lock()
                        .unwrap()
                        .remove(&target_id)
                        .unwrap_or_else(|| json!({"algoId": target_id, "symbol": "SOLUSDC", "side": "SELL"}));
                    canceled["algoStatus"] = json!("CANCELED");
                    Json(canceled)
                },
            ),
        )
        .route(
            "/fapi/v1/openAlgoOrders",
            get(|axum::extract::State(st): axum::extract::State<MockAlgoExchange>| async move {
                let items: Vec<Value> = st.orders.lock().unwrap().values().cloned().collect();
                Json(Value::Array(items))
            }),
        )
        .route(
            "/fapi/v1/klines",
            get(|| async {
                Json(json!([[
                    1_700_000_000_000i64,
                    "100.0",
                    "105.5",
                    "99.5",
                    "104.25",
                    "1234.5",
                    1_700_000_059_999i64,
                    "0",
                    10,
                    "0",
                    "0",
                    "0"
                ]]))
            }),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let cfg = crate::config::ExchangeConfig {
        api_key: "algo-key".into(),
        api_secret: "algo-secret".into(),
        ..Default::default()
    };
    let client = BinanceFuturesClient::with_base_url(&cfg, url);

    // Reject closePosition=true + quantity combination locally.
    let invalid = client
        .place_stop_market_order(NewStopMarketRequest {
            symbol: "SOLUSDC",
            side: "SELL",
            position_side: "LONG",
            trigger_price: "95",
            quantity: Some("1"),
            close_position: true,
            client_algo_id: "msl_bad",
            working_type: "MARK_PRICE",
        })
        .await;
    assert!(matches!(invalid, Err(ExchangeError::RequestRejected(_))));

    // Place valid closePosition=true STOP_MARKET.
    let placed = client
        .place_stop_market_order(NewStopMarketRequest {
            symbol: "SOLUSDC",
            side: "SELL",
            position_side: "LONG",
            trigger_price: "95",
            quantity: None,
            close_position: true,
            client_algo_id: "msl_ok_1",
            working_type: "MARK_PRICE",
        })
        .await
        .unwrap();
    assert_eq!(placed.algo_id, 9001);
    assert!(placed.is_open());
    assert!(placed.matches_leg(PositionLegScope::Long));
    assert!(!placed.matches_leg(PositionLegScope::Short));

    let post_params = state.last_post_params.lock().unwrap()[0].clone();
    assert_eq!(
        post_params.get("algoType").map(String::as_str),
        Some("CONDITIONAL")
    );
    assert_eq!(
        post_params.get("type").map(String::as_str),
        Some("STOP_MARKET")
    );
    assert_eq!(
        post_params.get("closePosition").map(String::as_str),
        Some("true")
    );
    assert!(!post_params.contains_key("quantity"));
    assert!(!post_params.contains_key("reduceOnly"));

    let open = client.get_open_algo_orders("SOLUSDC").await.unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].algo_id, 9001);

    let queried = client
        .get_algo_order("SOLUSDC", Some(9001), None)
        .await
        .unwrap();
    assert!(queried.is_some());

    let canceled = client
        .cancel_algo_order("SOLUSDC", Some(9001), None)
        .await
        .unwrap();
    assert!(canceled.is_terminal());

    let missing = client
        .get_algo_order("SOLUSDC", Some(9001), None)
        .await
        .unwrap();
    assert!(missing.is_none());

    // -2021 maps explicitly to WouldImmediatelyTrigger.
    state
        .trigger_2021
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err_2021 = client
        .place_stop_market_order(NewStopMarketRequest {
            symbol: "SOLUSDC",
            side: "SELL",
            position_side: "LONG",
            trigger_price: "95",
            quantity: None,
            close_position: true,
            client_algo_id: "msl_2021",
            working_type: "MARK_PRICE",
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err_2021,
        ExchangeError::WouldImmediatelyTrigger(_)
    ));

    // get_klines parses Binance candle arrays cleanly.
    let klines = client.get_klines("SOLUSDC", "1h", 1, None).await.unwrap();
    assert_eq!(klines.len(), 1);
    assert_eq!(klines[0].open, dec!(100));
    assert_eq!(klines[0].high, dec!(105.5));
    assert_eq!(klines[0].low, dec!(99.5));
    assert_eq!(klines[0].close, dec!(104.25));
    assert_eq!(klines[0].volume, dec!(1234.5));
    assert!(klines[0].is_closed);

    server.abort();
}
