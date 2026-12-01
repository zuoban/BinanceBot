use super::super::backtest::{run_backtest_handler, BacktestService};
use super::super::exchange_preview::ExchangePreviewService;
use super::super::*;
use super::auth_state;
use crate::config::AppConfig;
use crate::db::Database;
use crate::exchange::BinanceFuturesClient;
use std::sync::atomic::{AtomicUsize, Ordering};

async fn start_mock_binance(
    kline_rows: Vec<serde_json::Value>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let kline_hits = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&kline_hits);
    let rows = Arc::new(kline_rows);
    let app = Router::new()
        .route(
            "/fapi/v1/exchangeInfo",
            get(|| async {
                Json(serde_json::json!({
                    "symbols": [{
                        "symbol": "SOLUSDC",
                        "status": "TRADING",
                        "baseAsset": "SOL",
                        "quoteAsset": "USDC",
                        "pricePrecision": 2,
                        "quantityPrecision": 2,
                        "filters": [
                            {"filterType": "PRICE_FILTER", "minPrice": "0.10", "maxPrice": "100000.00", "tickSize": "0.01"},
                            {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "100000.00", "stepSize": "0.01"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5.0"}
                        ]
                    }]
                }))
            }),
        )
        .route(
            "/fapi/v1/klines",
            get(move || {
                let hits = Arc::clone(&hits);
                let rows = Arc::clone(&rows);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    Json((*rows).clone())
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base_url, kline_hits, server)
}

fn test_backtest_router(service: Arc<BacktestService>) -> Router {
    Router::new()
        .route("/api/backtest", post(run_backtest_handler))
        .layer(Extension(service))
}

async fn post_json(
    router: &Router,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

#[tokio::test]
async fn backtest_route_requires_auth_when_admin_password_enabled() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    let state = auth_state(AppConfig::default(), db, tx);
    let connect_info =
        axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 12345)));
    let router = create_router(state).layer(Extension(connect_info));
    let (status, body) = post_json(
        &router,
        "/api/backtest",
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["success"], false);
}

#[tokio::test]
async fn backtest_route_validates_inputs_before_calling_exchange() {
    let preview = ExchangePreviewService::with_client(BinanceFuturesClient::with_base_url(
        &AppConfig::default().exchange,
        "http://127.0.0.1:1".into(),
    ));
    let service = BacktestService::with_klines_url(preview, "http://127.0.0.1:1/klines".into());
    let router = test_backtest_router(service);

    // Malformed JSON
    let bad_json_res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/backtest")
                .header("content-type", "application/json")
                .body(axum::body::Body::from("{bad json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_json_res.status(), StatusCode::BAD_REQUEST);

    let invalid_cases = vec![
        serde_json::json!({
            "symbol": "bad-symbol!",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "interval": "2m"
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "days": 0
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "interval": "1d",
            "days": 1826
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "interval": "1m",
            "days": 90
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "maker_fee_rate": "1"
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "funding_rate_8h": "0.2"
        }),
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "1",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "capital": "0"
        }),
    ];

    for payload in invalid_cases {
        let (status, body) = post_json(&router, "/api/backtest", payload.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "payload={payload}");
        assert_eq!(body["success"], false);
    }
}

#[tokio::test]
async fn backtest_route_rejects_unaligned_grid_interval_with_exchange_rules() {
    let (base_url, _hits, server) = start_mock_binance(vec![]).await;
    let preview = ExchangePreviewService::with_client(BinanceFuturesClient::with_base_url(
        &AppConfig::default().exchange,
        base_url.clone(),
    ));
    let service = BacktestService::with_klines_url(preview, format!("{base_url}/fapi/v1/klines"));
    let router = test_backtest_router(service);

    let (status, body) = post_json(
        &router,
        "/api/backtest",
        serde_json::json!({
            "symbol": "SOLUSDC",
            "direction": "LONG",
            "grid_interval": "0.005",
            "order_amount_usdc": "100",
            "buy_window": 3,
            "sell_window": 3,
            "interval": "5m",
            "days": 7
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["success"], false);
    server.abort();
}

#[tokio::test]
async fn backtest_route_runs_simulation_caches_klines_warns_on_zero_fills_and_limits_concurrency() {
    let t0 = 1_700_000_000_000_i64;
    let (base_url, kline_hits, server) = start_mock_binance(vec![
        serde_json::json!([t0, "100.00", "101.00", "98.50", "99.00", "0", t0 + 299_999]),
        serde_json::json!([
            t0 + 300_000,
            "99.00",
            "102.50",
            "98.50",
            "101.50",
            "0",
            t0 + 599_999
        ]),
        serde_json::json!([
            t0 + 600_000,
            "101.50",
            "103.00",
            "100.50",
            "102.00",
            "0",
            t0 + 899_999
        ]),
    ])
    .await;
    let preview = ExchangePreviewService::with_client(BinanceFuturesClient::with_base_url(
        &AppConfig::default().exchange,
        base_url.clone(),
    ));
    let service = BacktestService::with_klines_url(preview, format!("{base_url}/fapi/v1/klines"));
    let router = test_backtest_router(Arc::clone(&service));

    let valid_req = serde_json::json!({
        "symbol": " solusdc ",
        "direction": "LONG",
        "grid_interval": "1",
        "order_amount_usdc": "100",
        "buy_window": 3,
        "sell_window": 3,
        "interval": "5m",
        "days": 7,
        "maker_fee_rate": "0.0002",
        "funding_rate_8h": "0",
        "capital": "1000"
    });
    let (status1, body1) = post_json(&router, "/api/backtest", valid_req.clone()).await;
    assert_eq!(status1, StatusCode::OK, "body={body1}");
    assert_eq!(body1["success"], true);
    assert_eq!(body1["data"]["symbol"], "SOLUSDC");
    assert_eq!(body1["data"]["cached_klines"], false);
    assert_eq!(body1["data"]["last_close_ms"], t0 + 899_999);
    assert!(body1["data"]["report"]["fills"].as_u64().unwrap() > 0);
    assert_eq!(body1["data"]["curve"].as_array().unwrap().len(), 3);
    assert_eq!(body1["data"]["warnings"].as_array().unwrap().len(), 0);
    assert_eq!(kline_hits.load(Ordering::SeqCst), 1);

    // Second run with same (symbol, interval, days) uses cached klines and returns warning when zero fills occur.
    let zero_fill_req = serde_json::json!({
        "symbol": "SOLUSDC",
        "direction": "LONG",
        "grid_interval": "1",
        "order_amount_usdc": "100",
        "buy_window": 3,
        "sell_window": 3,
        "min_price": "200",
        "max_price": "210",
        "interval": "5m",
        "days": 7
    });
    let (status2, body2) = post_json(&router, "/api/backtest", zero_fill_req).await;
    assert_eq!(status2, StatusCode::OK, "body={body2}");
    assert_eq!(body2["data"]["cached_klines"], true);
    assert_eq!(body2["data"]["report"]["fills"], 0);
    assert_eq!(body2["data"]["warnings"].as_array().unwrap().len(), 1);
    assert_eq!(kline_hits.load(Ordering::SeqCst), 1);

    // Exhaust concurrency semaphore permits -> 429 Too Many Requests.
    let _p1 = service.semaphore().clone().acquire_owned().await.unwrap();
    let _p2 = service.semaphore().clone().acquire_owned().await.unwrap();
    let (status3, body3) = post_json(&router, "/api/backtest", valid_req).await;
    assert_eq!(status3, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body3["success"], false);
    server.abort();
}

#[tokio::test]
async fn backtest_route_supports_martingale_with_sweep_and_benchmark_metrics() {
    let t0 = 1_700_000_000_000_i64;
    let (base_url, _hits, server) = start_mock_binance(vec![
        serde_json::json!([t0, "100.00", "100.50", "99.50", "100.00", "0", t0 + 299_999]),
        serde_json::json!([
            t0 + 300_000,
            "100.00",
            "100.00",
            "97.50",
            "98.00",
            "0",
            t0 + 599_999
        ]),
        serde_json::json!([
            t0 + 600_000,
            "98.00",
            "102.00",
            "98.00",
            "101.50",
            "0",
            t0 + 899_999
        ]),
    ])
    .await;
    let preview = ExchangePreviewService::with_client(BinanceFuturesClient::with_base_url(
        &AppConfig::default().exchange,
        base_url.clone(),
    ));
    let service = BacktestService::with_klines_url(preview, format!("{base_url}/fapi/v1/klines"));
    let router = test_backtest_router(service);

    let mg_req = serde_json::json!({
        "symbol": "SOLUSDC",
        "strategy_type": "martingale",
        "direction": "LONG",
        "martingale_config": {
            "direction": "LONG",
            "base_order_usdc": "100",
            "safety_order_usdc": "100",
            "max_safety_orders": 3,
            "price_deviation_pct": "2",
            "step_scale": "1",
            "volume_scale": "1.5",
            "active_safety_window": 3,
            "take_profit_pct": "1.5",
            "trailing_tp_callback_pct": null,
            "stop_loss_pct": "15",
            "stop_after_stop_loss": true,
            "auto_restart": true,
            "entry_rsi": null,
            "base_order_type": "MARKET",
            "post_only_safety": true,
            "max_position_usdc": null,
            "min_liquidation_distance_pct": null
        },
        "martingale_sweep": {
            "price_deviation_pct": ["1.5", "2"],
            "step_scale": ["1"],
            "volume_scale": ["1.5"],
            "take_profit_pct": ["1.2", "1.5"]
        },
        "interval": "5m",
        "days": 7,
        "maker_fee_rate": "0.0002",
        "taker_fee_rate": "0.0005",
        "slippage_bps": "2",
        "funding_rate_8h": "0",
        "capital": "1000"
    });
    let (status, body) = post_json(&router, "/api/backtest", mg_req).await;
    assert_eq!(status, StatusCode::OK, "body={body}");
    assert_eq!(body["data"]["strategy_type"], "martingale");
    assert!(body["data"]["report"]["rounds_or_trades"].as_u64().unwrap() >= 1);
    assert!(body["data"]["report"]["buy_hold_return_pct"].is_string());
    assert_eq!(body["data"]["sweep_rows"].as_array().unwrap().len(), 4);

    // Trend backtest & sweep (including top-level direction="BOTH" sent by console)
    let trend_req = serde_json::json!({
        "symbol": "SOLUSDC",
        "strategy_type": "trend",
        "direction": "BOTH",
        "trend_config": {
            "direction": "BOTH",
            "kline_interval": "5m",
            "template": { "template": "donchian", "entry_period": 2, "exit_period": 2, "filter_ema_period": null },
            "sizing": { "mode": "fixed_notional", "order_usdc": "200" },
            "atr_period": 2,
            "stop_atr_mult": "2.0",
            "trailing_activation_pct": "1.0",
            "trailing_callback_pct": "1.0",
            "trailing_atr_mult": null,
            "sl_update_debounce_pct": "0.2",
            "max_position_usdc": "1000",
            "min_liquidation_distance_pct": null
        },
        "trend_sweep": {
            "primary_periods": [2, 3],
            "secondary_params": ["2"],
            "stop_atr_mults": ["2.0", "2.5"],
            "trailing_atr_mults": []
        },
        "interval": "5m",
        "days": 7,
        "maker_fee_rate": "0.0002",
        "taker_fee_rate": "0.0005",
        "slippage_bps": "2",
        "funding_rate_8h": "0",
        "capital": "1000"
    });
    let (status_tr, body_tr) = post_json(&router, "/api/backtest", trend_req.clone()).await;
    assert_eq!(status_tr, StatusCode::OK, "body={body_tr}");
    assert_eq!(body_tr["data"]["strategy_type"], "trend");
    assert_eq!(body_tr["data"]["direction"], "BOTH");
    assert_eq!(
        body_tr["data"]["trend_sweep_rows"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    // Multi-year Trend backtest (e.g. 1095 days on 4h = 6,570 candles <= 45,000) succeeds.
    let mut multi_year_req = trend_req.clone();
    multi_year_req["interval"] = serde_json::json!("4h");
    multi_year_req["days"] = serde_json::json!(1095);
    multi_year_req["trend_config"]["kline_interval"] = serde_json::json!("4h");
    multi_year_req
        .as_object_mut()
        .unwrap()
        .remove("trend_sweep");
    let (status_3y, body_3y) = post_json(&router, "/api/backtest", multi_year_req).await;
    assert_eq!(status_3y, StatusCode::OK, "body={body_3y}");
    assert_eq!(body_3y["data"]["days"], 1095);

    // Trend backtest must reject interval mismatch with trend_config.kline_interval.
    let mut bad_interval_req = trend_req;
    bad_interval_req["interval"] = serde_json::json!("15m");
    let (status_bad, body_bad) = post_json(&router, "/api/backtest", bad_interval_req).await;
    assert_eq!(status_bad, StatusCode::BAD_REQUEST, "body={body_bad}");
    assert_eq!(body_bad["success"], false);

    // Grid backtest must still reject direction="BOTH".
    let grid_both_req = serde_json::json!({
        "symbol": "SOLUSDC",
        "strategy_type": "grid",
        "direction": "BOTH",
        "grid_interval": "1",
        "order_amount_usdc": "100",
        "buy_window": 3,
        "sell_window": 3,
    });
    let (status_grid_bad, body_grid_bad) = post_json(&router, "/api/backtest", grid_both_req).await;
    assert_eq!(
        status_grid_bad,
        StatusCode::BAD_REQUEST,
        "body={body_grid_bad}"
    );
    assert_eq!(
        body_grid_bad["message"].as_str(),
        Some("网格策略方向仅支持 LONG 或 SHORT")
    );
    server.abort();
}
