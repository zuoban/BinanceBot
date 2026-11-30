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
            "days": 366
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
        serde_json::json!([t0, "100.00", "101.00", "98.50", "99.00"]),
        serde_json::json!([t0 + 300_000, "99.00", "102.50", "98.50", "101.50"]),
        serde_json::json!([t0 + 600_000, "101.50", "103.00", "100.50", "102.00"]),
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
