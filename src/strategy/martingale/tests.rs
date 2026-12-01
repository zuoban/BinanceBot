use super::ladder::*;
use super::state::MartingalePersistedState;
use super::MartingaleTradingEngine;
use crate::config::{
    AppConfig, MartingaleBaseOrderType, MartingaleConfig, RsiFilterConfig, StrategyConfig,
    StrategyType,
};
use crate::db::Database;
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::BinanceFuturesClient;
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::server::AppState;
use crate::strategy::precision::SymbolRules;
use crate::types::{
    BotControlAction, BotStatus, GridDirection, MartingalePhase, TickerInfo, TradingMode,
};
use axum::{
    extract::Query,
    http::StatusCode,
    routing::{delete, get, post},
    Json, Router,
};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{broadcast, mpsc};

fn test_martingale_app_config(symbol: &str, m_cfg: MartingaleConfig, live: bool) -> AppConfig {
    let mut cfg = AppConfig {
        strategy_id: Some(crate::config::new_strategy_id()),
        strategy_name: Some("测试马丁".into()),
        strategy: Some(StrategyConfig::Martingale(m_cfg.clone())),
        ..Default::default()
    };
    cfg.exchange.symbol = symbol.into();
    cfg.exchange.api_key = if live { "k".into() } else { String::new() };
    cfg.exchange.api_secret = if live { "s".into() } else { String::new() };
    cfg.grid.direction = m_cfg.direction;
    cfg
}

fn build_test_engine(
    cfg: AppConfig,
    db: Arc<Database>,
    base_url: Option<String>,
) -> (
    MartingaleTradingEngine,
    Arc<AppState>,
    mpsc::Sender<BotControlAction>,
) {
    let (action_tx, action_rx) = mpsc::channel(16);
    let (ticker_tx, ticker_rx) = broadcast::channel::<TickerInfo>(16);
    drop(ticker_tx);
    let client = match base_url {
        Some(url) => Arc::new(BinanceFuturesClient::with_base_url(&cfg.exchange, url)),
        None => Arc::new(BinanceFuturesClient::new(&cfg.exchange)),
    };
    let state = AppState::new(cfg, db, action_tx.clone());
    let engine = MartingaleTradingEngine::new_with_caches(
        state.clone(),
        client,
        action_rx,
        ticker_rx,
        Arc::new(AccountCache::default()),
        Arc::new(PositionCache::default()),
        Arc::new(MarketCache::default()),
        None,
    );
    (engine, state, action_tx)
}

async fn set_mark_price(state: &Arc<AppState>, symbol: &str, price: Decimal) {
    let mut ticker = state.ticker.write().await;
    ticker.symbol = symbol.into();
    ticker.last_price = price;
    ticker.mark_price = price;
    ticker.update_time = Utc::now();
    ticker.mark_update_time = Utc::now();
}

#[test]
fn safety_ladder_scales_deviation_and_notional_in_decimal() {
    let cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 3,
        price_deviation_pct: dec!(2),
        step_scale: dec!(2),
        volume_scale: dec!(1.5),
        active_safety_window: 2,
        take_profit_pct: dec!(1.5),
        trailing_tp_callback_pct: None,
        stop_loss_pct: Some(dec!(20)),
        ..Default::default()
    };
    let rules = SymbolRules::default();
    let ladder = build_safety_ladder(dec!(100), &cfg, &rules).unwrap();
    assert_eq!(ladder.len(), 3);
    // D1=2% -> 98, D2=2+4=6% -> 94, D3=6+8=14% -> 86
    assert_eq!(ladder[0].deviation_pct, dec!(2));
    assert_eq!(ladder[0].price, dec!(98));
    assert_eq!(ladder[1].deviation_pct, dec!(6));
    assert_eq!(ladder[1].price, dec!(94));
    assert_eq!(ladder[2].deviation_pct, dec!(14));
    assert_eq!(ladder[2].price, dec!(86));
    assert_eq!(
        compute_stop_loss_price(dec!(100), &cfg, &rules),
        Some(dec!(80))
    );
}

#[tokio::test]
async fn paper_round_lifecycle_safety_fill_avg_recompute_tp_and_auto_restart() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let m_cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(200),
        max_safety_orders: 3,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(1),
        active_safety_window: 2,
        take_profit_pct: dec!(2),
        trailing_tp_callback_pct: None,
        stop_loss_pct: Some(dec!(15)),
        auto_restart: true,
        stop_after_stop_loss: true,
        entry_rsi: None,
        trend_ema_filter: None,
        stop_loss_cooldown_bars: 0,
        base_order_type: MartingaleBaseOrderType::Market,
        post_only_safety: true,
        max_position_usdc: None,
        min_liquidation_distance_pct: None,
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg, false);
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    {
        *state.status.write().await = BotStatus::Running;
        *state.rules.write().await = SymbolRules {
            tick_size: dec!(0.01),
            step_size: dec!(0.01),
            min_qty: dec!(0.01),
            min_notional: dec!(5),
            max_price: dec!(100000),
            min_price: dec!(0.01),
            ..SymbolRules::default()
        };
    }
    engine.initialize().await.unwrap();

    // Tick 1 at 100 -> opens Round 1 base order, places safety #1 (98) and #2 (96), TP = 102
    set_mark_price(&state, "SOLUSDC", dec!(100)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(100)).await;
    assert_eq!(engine.rt.round_id, 1);
    assert_eq!(engine.rt.phase, MartingalePhase::ActiveRound);
    assert_eq!(engine.rt.base_entry_price, Some(dec!(100)));
    assert_eq!(engine.rt.active_safety_client_order_ids.len(), 2);

    // Tick 2 at 97.5 -> fills safety #1 at 98, recomputes weighted avg ~ 98.6667, lowers TP to ~100.64
    set_mark_price(&state, "SOLUSDC", dec!(97.5)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(97.5)).await;
    assert_eq!(engine.rt.filled_safety_indices.len(), 1);
    let avg_after_so1 = engine.rt.avg_entry_price.unwrap();
    assert!(avg_after_so1 < dec!(100) && avg_after_so1 > dec!(98));

    // Tick 3 at 101.5 -> triggers TP limit order fill, auto_restart=true resets phase to Idle while status stays Running
    set_mark_price(&state, "SOLUSDC", dec!(101.5)).await;
    engine
        .step_paper_on_mark_price("SOLUSDC", dec!(101.5))
        .await;
    assert_eq!(engine.rt.phase, MartingalePhase::Idle);
    assert_eq!(*state.status.read().await, BotStatus::Running);
    assert!(state.stats.read().await.total_realized_pnl > Decimal::ZERO);

    // Tick 4 at 101.5 -> automatically starts Round 2
    engine
        .step_paper_on_mark_price("SOLUSDC", dec!(101.5))
        .await;
    assert_eq!(engine.rt.round_id, 2);
    assert_eq!(engine.rt.phase, MartingalePhase::ActiveRound);
}

#[tokio::test]
async fn paper_trailing_take_profit_activates_and_closes_on_callback() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let m_cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 2,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(1),
        active_safety_window: 2,
        take_profit_pct: dec!(2),
        trailing_tp_callback_pct: Some(dec!(1)),
        stop_loss_pct: None,
        auto_restart: false,
        ..Default::default()
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg, false);
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    set_mark_price(&state, "SOLUSDC", dec!(100)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(100)).await;
    assert_eq!(engine.rt.phase, MartingalePhase::ActiveRound);

    // Surge to 105 -> activates TrailingTakeProfit with peak 105
    set_mark_price(&state, "SOLUSDC", dec!(105)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(105)).await;
    assert_eq!(engine.rt.phase, MartingalePhase::TrailingTakeProfit);
    assert_eq!(engine.rt.trailing_extreme_price, Some(dec!(105)));

    // Pull back 1.1% to 103.8 -> triggers 1% trailing callback market close; auto_restart=false pauses
    set_mark_price(&state, "SOLUSDC", dec!(103.8)).await;
    engine
        .step_paper_on_mark_price("SOLUSDC", dec!(103.8))
        .await;
    assert_eq!(engine.rt.phase, MartingalePhase::Idle);
    assert_eq!(*state.status.read().await, BotStatus::Paused);
    assert!(state.position.read().await.size.is_zero());
}

#[tokio::test]
async fn paper_hard_stop_loss_flattens_and_pauses_when_enabled() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let m_cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 2,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(1),
        active_safety_window: 2,
        take_profit_pct: dec!(2),
        trailing_tp_callback_pct: None,
        stop_loss_pct: Some(dec!(10)),
        stop_after_stop_loss: true,
        auto_restart: true,
        ..Default::default()
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg, false);
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    set_mark_price(&state, "SOLUSDC", dec!(100)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(100)).await;
    assert!(engine.paper_stop_order.is_some());

    // Drop below hard stop loss (90) -> flattens and pauses despite auto_restart=true
    set_mark_price(&state, "SOLUSDC", dec!(89)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(89)).await;
    assert_eq!(engine.rt.phase, MartingalePhase::Idle);
    assert_eq!(*state.status.read().await, BotStatus::Paused);
    assert!(state.position.read().await.size.is_zero());
}

#[tokio::test]
async fn hot_config_update_and_sqlite_restart_recovery_preserve_round_boundaries() {
    let db = Arc::new(Database::open(":memory:").unwrap());
    let m_cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 2,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(1),
        active_safety_window: 2,
        take_profit_pct: dec!(2),
        stop_loss_pct: Some(dec!(10)),
        ..Default::default()
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg.clone(), false);
    let (mut engine, state, _tx) = build_test_engine(app_cfg.clone(), Arc::clone(&db), None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    set_mark_price(&state, "SOLUSDC", dec!(100)).await;
    engine.step_paper_on_mark_price("SOLUSDC", dec!(100)).await;
    assert_eq!(engine.rt.phase, MartingalePhase::ActiveRound);

    // Modify both immediate (TP=3%, SL=12%) and next-round (base=250, RSI) fields while ActiveRound
    let mut updated_mg = m_cfg.clone();
    updated_mg.take_profit_pct = dec!(3);
    updated_mg.stop_loss_pct = Some(dec!(12));
    updated_mg.base_order_usdc = dec!(250);
    updated_mg.entry_rsi = Some(RsiFilterConfig {
        interval: "15m".into(),
        period: 14,
        threshold: dec!(35),
    });
    let mut updated_app = app_cfg.clone();
    updated_app.strategy = Some(StrategyConfig::Martingale(updated_mg.clone()));
    engine
        .apply_config_update(updated_app.clone())
        .await
        .unwrap();

    assert_eq!(engine.rt.active_round_config.take_profit_pct, dec!(3));
    assert_eq!(engine.rt.active_round_config.stop_loss_pct, Some(dec!(12)));
    assert_eq!(engine.rt.active_round_config.base_order_usdc, dec!(100));
    assert!(engine.rt.next_round_config.is_some());

    // Recreate engine using same SQLite DB -> initialize() restores round_id, phase, next_round_config, and orders
    let (mut recovered, _state2, _tx2) = build_test_engine(updated_app, db, None);
    recovered.initialize().await.unwrap();
    assert_eq!(recovered.rt.round_id, 1);
    assert_eq!(recovered.rt.phase, MartingalePhase::ActiveRound);
    assert_eq!(recovered.rt.active_round_config.take_profit_pct, dec!(3));
    assert!(recovered.rt.next_round_config.is_some());

    // After settling round, next_round_config becomes active
    let _ = recovered.rt.reset_for_next_round();
    assert_eq!(recovered.rt.active_round_config.base_order_usdc, dec!(250));
    assert!(recovered.rt.active_round_config.entry_rsi.is_some());
    assert!(recovered.rt.next_round_config.is_none());

    // Also verify CloseRound flattens and pauses cleanly
    let (mut engine_close, state_close, _tx3) =
        build_test_engine(app_cfg, Arc::new(Database::open(":memory:").unwrap()), None);
    *state_close.status.write().await = BotStatus::Running;
    engine_close.initialize().await.unwrap();
    set_mark_price(&state_close, "SOLUSDC", dec!(100)).await;
    engine_close
        .step_paper_on_mark_price("SOLUSDC", dec!(100))
        .await;
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    engine_close
        .handle_control_action(BotControlAction::CloseRound {
            expected_mode: TradingMode::Paper,
            reply: reply_tx,
        })
        .await;
    reply_rx.await.unwrap().unwrap();
    assert_eq!(engine_close.rt.phase, MartingalePhase::Idle);
    assert_eq!(*state_close.status.read().await, BotStatus::Paused);
    assert!(state_close.position.read().await.size.is_zero());

    // Pure state helper check
    let mut st = MartingalePersistedState::new(m_cfg);
    st.record_entry_fill(dec!(100), dec!(1), true);
    st.record_entry_fill(dec!(95), dec!(2), false);
    assert_eq!(st.position_qty, dec!(3));
    assert_eq!(st.avg_entry_price, Some(dec!(290) / dec!(3)));
    assert_eq!(StrategyType::Martingale.as_str(), "martingale");
}

#[tokio::test]
async fn live_stop_loss_2021_executes_immediate_market_close_fallback() {
    let market_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&market_hits);
    let app = Router::new()
        .route(
            "/fapi/v1/algoOrder",
            post(|| async {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"code": -2021, "msg": "Order would immediately trigger."})),
                )
            })
            .delete(|| async { Json(json!({"code": 200, "msg": "ok"})) }),
        )
        .route(
            "/fapi/v1/order",
            post(move |Query(q): Query<HashMap<String, String>>| {
                let hits = Arc::clone(&hits_clone);
                async move {
                    if q.get("type").map(String::as_str) == Some("MARKET") {
                        hits.fetch_add(1, Ordering::SeqCst);
                    }
                    Json(json!({
                        "orderId": 9001,
                        "clientOrderId": q.get("newClientOrderId").cloned().unwrap_or_default(),
                        "symbol": "SOLUSDC",
                        "side": q.get("side").cloned().unwrap_or_default(),
                        "positionSide": q.get("positionSide").cloned(),
                        "type": "MARKET",
                        "timeInForce": "GTC",
                        "status": "FILLED",
                        "price": "0",
                        "avgPrice": "88.0",
                        "origQty": q.get("quantity").cloned().unwrap_or_else(|| "1".into()),
                        "executedQty": q.get("quantity").cloned().unwrap_or_else(|| "1".into())
                    }))
                }
            })
            .delete(|| async { Json(json!({"orderId": 1, "status": "CANCELED"})) }),
        )
        .route("/fapi/v1/openOrders", get(|| async { Json(json!([])) }))
        .route("/fapi/v1/openAlgoOrders", get(|| async { Json(json!([])) }))
        .route(
            "/fapi/v1/allOpenOrders",
            delete(|| async { Json(json!({"code": 200, "msg": "done"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let m_cfg = MartingaleConfig {
        direction: GridDirection::Long,
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 2,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(1),
        active_safety_window: 2,
        take_profit_pct: dec!(2),
        stop_loss_pct: Some(dec!(10)),
        ..Default::default()
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg, true);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, Some(base_url));
    engine.rt.round_id = 1;
    engine.rt.phase = MartingalePhase::ActiveRound;
    engine.rt.record_entry_fill(dec!(100), dec!(1), true);
    let rules = state.rules.read().await.clone();

    let fallback = engine
        .sync_live_stop_loss("SOLUSDC", &rules, dec!(89))
        .await
        .unwrap();
    assert!(fallback.is_some());
    assert_eq!(market_hits.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn hot_config_and_trend_ema_cooldown_gate_entry() {
    let legacy_json =
        serde_json::to_value(MartingalePersistedState::new(MartingaleConfig::default())).unwrap();
    let mut legacy_obj = legacy_json.as_object().unwrap().clone();
    legacy_obj.remove("last_trend_ema");
    legacy_obj.remove("last_trend_close");
    legacy_obj.remove("last_trend_kline_close_ms");
    legacy_obj.remove("cooldown_remaining_bars");
    let decoded: MartingalePersistedState =
        serde_json::from_value(serde_json::Value::Object(legacy_obj)).unwrap();
    assert_eq!(decoded.last_trend_ema, None);
    assert_eq!(decoded.cooldown_remaining_bars, 0);

    let mut st = MartingalePersistedState::new(MartingaleConfig::default());
    st.phase = MartingalePhase::ActiveRound;
    let mut incoming = MartingaleConfig {
        trend_ema_filter: Some(crate::config::TrendEmaFilterConfig {
            interval: "1h".into(),
            period: 10,
        }),
        stop_loss_cooldown_bars: 3,
        ..Default::default()
    };
    let outcome = st.apply_hot_config(incoming.clone());
    assert!(outcome.next_round_queued);
    assert!(outcome.resync_kline);
    assert_eq!(st.active_round_config.stop_loss_cooldown_bars, 3);
    assert!(st.reset_for_next_round());
    assert_eq!(
        st.active_round_config.trend_ema_filter,
        incoming.trend_ema_filter
    );

    incoming.stop_loss_cooldown_bars = 2;
    let db = Arc::new(Database::open(":memory:").unwrap());
    let app_cfg = test_martingale_app_config("SOLUSDC", incoming, false);
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();
    engine.trend_ema = Some(crate::strategy::indicators::Ema::new(5).unwrap());

    // Warmup 5 ascending 1h bars -> EMA ready, price above EMA
    for i in 0..5 {
        let px = dec!(100) + Decimal::from(i * 2);
        engine
            .handle_trend_kline_bar(crate::types::KlineBar {
                open_time_ms: i as i64 * 3_600_000,
                close_time_ms: (i as i64 + 1) * 3_600_000,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: Decimal::ZERO,
                is_closed: true,
            })
            .await;
    }
    assert!(engine.rt.last_trend_ema.is_some());
    // Set SL cooldown active + verify entry blocked until 2 closed bars pass
    engine.rt.cooldown_remaining_bars = 2;
    assert!(!engine.entry_filters_allow_open(Some(dec!(120))));
    engine
        .handle_trend_kline_bar(crate::types::KlineBar {
            open_time_ms: 5 * 3_600_000,
            close_time_ms: 6 * 3_600_000,
            open: dec!(90),
            high: dec!(90),
            low: dec!(90),
            close: dec!(90),
            volume: Decimal::ZERO,
            is_closed: true,
        })
        .await;
    assert_eq!(engine.rt.cooldown_remaining_bars, 1);
    assert!(!engine.entry_filters_allow_open(Some(dec!(120))));

    // Below EMA blocks Long even after cooldown clears
    engine
        .handle_trend_kline_bar(crate::types::KlineBar {
            open_time_ms: 6 * 3_600_000,
            close_time_ms: 7 * 3_600_000,
            open: dec!(80),
            high: dec!(80),
            low: dec!(80),
            close: dec!(80),
            volume: Decimal::ZERO,
            is_closed: true,
        })
        .await;
    assert_eq!(engine.rt.cooldown_remaining_bars, 0);
    let ema = engine.rt.last_trend_ema.unwrap();
    assert!(!engine.entry_filters_allow_open(Some(ema - dec!(1))));
    assert!(engine.entry_filters_allow_open(Some(ema + dec!(1))));
}

#[tokio::test]
async fn live_martingale_waiting_entry_global_limit_and_sl_pnl_sync() {
    // 1. Live step transitions Idle -> WaitingEntry when cooldown/filter blocks opening.
    let m_cfg = MartingaleConfig {
        stop_loss_cooldown_bars: 2,
        ..Default::default()
    };
    let app_cfg = test_martingale_app_config("SOLUSDC", m_cfg, true);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, Arc::clone(&db), None);
    *state.status.write().await = BotStatus::Running;
    engine.rt.cooldown_remaining_bars = 2;
    engine.step_live_on_mark_price("SOLUSDC", dec!(100)).await;
    assert_eq!(engine.rt.phase, MartingalePhase::WaitingEntry);

    // 2. Global limit blocks replenish_safety_and_tp from placing live/paper safety orders.
    let limit_cfg = test_martingale_app_config("SOLUSDC", MartingaleConfig::default(), false);
    let (mut limited_engine, limited_state, _tx2) =
        build_test_engine(limit_cfg, Arc::clone(&db), None);
    *limited_state.status.write().await = BotStatus::Running;
    limited_engine.rt.round_id = 1;
    limited_engine.rt.phase = MartingalePhase::ActiveRound;
    limited_engine
        .rt
        .record_entry_fill(dec!(100), dec!(1), true);
    let mut other_cfg = AppConfig::default();
    other_cfg.exchange.symbol = "BTCUSDC".into();
    other_cfg.global_max_position_notional = Some(dec!(50));
    let other_state = AppState::new(other_cfg, Arc::clone(&db), mpsc::channel(4).0);
    {
        let mut p = other_state.position.write().await;
        p.symbol = "BTCUSDC".into();
        p.size = dec!(1);
        p.mark_price = dec!(100);
        p.update_time = Some(Utc::now());
        other_state
            .global_position_initialized
            .store(true, Ordering::SeqCst);
        other_state
            .global_position_ready
            .store(true, Ordering::SeqCst);
        limited_state
            .global_position_initialized
            .store(true, Ordering::SeqCst);
        limited_state
            .global_position_ready
            .store(true, Ordering::SeqCst);
        limited_state
            .config
            .write()
            .await
            .global_max_position_notional = Some(dec!(50));
    }
    let global =
        crate::server::state::GlobalPositionLimit::new(Arc::new(tokio::sync::RwLock::new(vec![
            limited_state.clone(),
            other_state.clone(),
        ])));
    global.membership_ready.store(true, Ordering::SeqCst);
    let _ = limited_state
        .global_position_limit
        .set(Arc::downgrade(&global));
    let _ = other_state
        .global_position_limit
        .set(Arc::downgrade(&global));
    assert!(global.check().await);
    let rules = limited_state.rules.read().await.clone();
    limited_engine
        .replenish_safety_and_tp("SOLUSDC", &rules, true)
        .await;
    assert!(limited_engine.rt.active_safety_client_order_ids.is_empty());

    // 3. Live sync_cycle detects triggered STOP_MARKET algo -> estimates negative PnL from actual_price & records trade.
    let app = Router::new()
        .route(
            "/fapi/v1/exchangeInfo",
            get(|| async {
                Json(json!({
                    "symbols": [{
                        "symbol": "SOLUSDC",
                        "status": "TRADING",
                        "pricePrecision": 2,
                        "quantityPrecision": 3,
                        "filters": [
                            {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100000", "tickSize": "0.01"},
                            {"filterType": "LOT_SIZE", "minQty": "0.01", "maxQty": "10000", "stepSize": "0.01"},
                            {"filterType": "MARKET_LOT_SIZE", "minQty": "0.01", "maxQty": "10000", "stepSize": "0.01"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"}
                        ]
                    }]
                }))
            }),
        )
        .route(
            "/fapi/v2/positionRisk",
            get(|| async {
                Json(json!([{
                    "symbol": "SOLUSDC",
                    "positionAmt": "0",
                    "entryPrice": "0",
                    "markPrice": "85",
                    "unRealizedProfit": "0",
                    "liquidationPrice": "0",
                    "leverage": "5",
                    "positionSide": "LONG",
                    "updateTime": 1_700_000_000_000i64
                }]))
            }),
        )
        .route(
            "/fapi/v2/account",
            get(|| async {
                Json(json!({
                    "totalWalletBalance": "1000",
                    "availableBalance": "1000",
                    "totalMarginBalance": "1000",
                    "totalUnrealizedProfit": "0",
                    "assets": [{
                        "asset": "USDC",
                        "walletBalance": "1000",
                        "availableBalance": "1000",
                        "marginBalance": "1000",
                        "unrealizedProfit": "0"
                    }]
                }))
            }),
        )
        .route("/fapi/v1/openOrders", get(|| async { Json(json!([])) }))
        .route("/fapi/v1/openAlgoOrders", get(|| async { Json(json!([])) }))
        .route(
            "/fapi/v1/algoOrder",
            get(|| async {
                Json(json!({
                    "algoId": 5555,
                    "clientAlgoId": "msl_test_sl",
                    "algoType": "CONDITIONAL",
                    "orderType": "STOP_MARKET",
                    "symbol": "SOLUSDC",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "algoStatus": "TRIGGERED",
                    "actualPrice": "85.00"
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let sl_app_cfg = test_martingale_app_config("SOLUSDC", MartingaleConfig::default(), true);
    let (mut sl_engine, sl_state, _tx3) = build_test_engine(
        sl_app_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        Some(base_url),
    );
    *sl_state.status.write().await = BotStatus::Running;
    sl_engine.rt.round_id = 1;
    sl_engine.rt.phase = MartingalePhase::ActiveRound;
    sl_engine.rt.record_entry_fill(dec!(100), dec!(2), true);
    sl_engine.rt.active_stop_algo_id = Some(5555);
    sl_engine.rt.active_stop_client_algo_id = Some("msl_test_sl".into());

    sl_engine.sync_cycle().await;
    assert_eq!(sl_engine.rt.phase, MartingalePhase::Idle);
    assert_eq!(*sl_state.status.read().await, BotStatus::Paused);
    assert_eq!(sl_state.stats.read().await.total_trades, 1);
    let logs = sl_state.recent_logs.read().await;
    assert!(
        logs.iter().any(|l| l.message.contains("净盈亏 -")),
        "expected negative stop-loss net PnL in logs, got: {:?}",
        logs.iter().map(|l| &l.message).collect::<Vec<_>>()
    );
    server.abort();
}

#[tokio::test]
async fn martingale_global_risk_cancel_clears_flags_and_paper_settle_clears_safety_orders() {
    use crate::strategy::core::PaperBroker;
    use crate::strategy::martingale::orders;
    use crate::telegram::MartingaleRoundOutcome;

    let app_cfg = test_martingale_app_config("SOLUSDC", MartingaleConfig::default(), false);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, Arc::clone(&db), None);
    engine.initialize().await.unwrap();
    *state.status.write().await = BotStatus::Running;

    // 1. GlobalRiskCancel clears global_cancel_pending and global_cancel_queued so recovery is not permanently blocked.
    state.global_cancel_pending.store(true, Ordering::SeqCst);
    state.global_cancel_queued.store(true, Ordering::SeqCst);
    engine
        .handle_control_action(BotControlAction::GlobalRiskCancel)
        .await;
    assert!(!state.global_cancel_pending.load(Ordering::SeqCst));
    assert!(!state.global_cancel_queued.load(Ordering::SeqCst));

    // 2. Paper WaitingEntry restart clears stale base client_order_id instead of deadlocking.
    engine.rt.phase = MartingalePhase::WaitingEntry;
    engine.rt.active_base_client_order_id = Some("mb_stale_123".into());
    let rules = state.rules.read().await.clone();
    engine.rehydrate_paper_orders("SOLUSDC", &rules).await;
    assert!(engine.rt.active_base_client_order_id.is_none());

    // 3. Paper settle_round clears remaining unfilled safety orders from active_orders.
    engine.rt.phase = MartingalePhase::ActiveRound;
    let mut ord = orders::grid_direction_for_limit_order(
        "SOLUSDC",
        "ms_1_test",
        crate::types::OrderSide::Buy,
        dec!(95),
        dec!(1),
        None,
        crate::types::OrderPurpose::Grid,
        "安全单 #1".into(),
    );
    PaperBroker::insert_order(&state, &mut ord).await;
    assert_eq!(state.active_orders.read().await.len(), 1);
    engine
        .settle_round("SOLUSDC", true, MartingaleRoundOutcome::TakeProfit, dec!(5))
        .await;
    assert!(
        state.active_orders.read().await.is_empty(),
        "settle_round in Paper mode must clear leftover safety orders"
    );
}
