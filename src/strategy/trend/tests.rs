use super::signals::{
    compute_entry_quantity, compute_initial_stop_price, should_move_stop_loss, TrendSignalAction,
    TrendSignalEvaluator,
};
use super::state::TrendPersistedState;
use super::TrendTradingEngine;
use crate::config::{
    AppConfig, StrategyConfig, StrategyType, SupertrendStopMode, TrendConfig, TrendDirectionMode,
    TrendSizingMode, TrendTemplateConfig,
};
use crate::db::Database;
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::BinanceFuturesClient;
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::server::AppState;
use crate::strategy::precision::SymbolRules;
use crate::types::{
    BotControlAction, BotStatus, GridDirection, KlineBar, TickerInfo, TradingMode,
    TrendPositionState,
};
use axum::{
    extract::Query,
    http::StatusCode,
    routing::{get, post},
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

fn closed_bar(t: i64, open: Decimal, high: Decimal, low: Decimal, close: Decimal) -> KlineBar {
    KlineBar {
        open_time_ms: t,
        close_time_ms: t + 60_000,
        open,
        high,
        low,
        close,
        volume: dec!(10),
        is_closed: true,
    }
}

fn test_trend_app_config(symbol: &str, t_cfg: TrendConfig, live: bool) -> AppConfig {
    let mut cfg = AppConfig {
        strategy_id: Some(crate::config::new_strategy_id()),
        strategy_name: Some("测试 CTA".into()),
        strategy: Some(StrategyConfig::Trend(t_cfg.clone())),
        ..Default::default()
    };
    cfg.exchange.symbol = symbol.into();
    cfg.exchange.api_key = if live { "k".into() } else { String::new() };
    cfg.exchange.api_secret = if live { "s".into() } else { String::new() };
    cfg.grid.direction = t_cfg.direction.default_grid_direction();
    cfg
}

fn build_test_engine(
    cfg: AppConfig,
    db: Arc<Database>,
    base_url: Option<String>,
) -> (
    TrendTradingEngine,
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
    let mut engine = TrendTradingEngine::new_with_caches(
        state.clone(),
        client,
        action_rx,
        ticker_rx,
        Arc::new(AccountCache::default()),
        Arc::new(PositionCache::default()),
        Arc::new(MarketCache::default()),
        None,
    );
    engine.runtime_loaded = true;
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
fn donchian_signal_is_strictly_non_lookahead_and_ema_filtered() {
    let cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        template: TrendTemplateConfig::Donchian {
            entry_period: 3,
            exit_period: 2,
            filter_ema_period: Some(5),
        },
        atr_period: 3,
        ..Default::default()
    };
    let mut eval = TrendSignalEvaluator::new(cfg).unwrap();
    let mut cooldown = 0usize;

    // Warm up 5 flat/downtrend bars (100..=104 upper stays <= 104).
    for i in 0..5 {
        let act = eval.push_bar_and_evaluate(
            &closed_bar(i * 60_000, dec!(100), dec!(102), dec!(98), dec!(100)),
            TrendPositionState::Flat,
            &mut cooldown,
        );
        assert_eq!(act, TrendSignalAction::Hold);
    }

    // Current bar makes a wick to 110 AND closes at 105: evaluated against prior channel upper 102 -> Enter Long!
    let breakout = eval.push_bar_and_evaluate(
        &closed_bar(300_000, dec!(101), dec!(110), dec!(101), dec!(105)),
        TrendPositionState::Flat,
        &mut cooldown,
    );
    assert!(matches!(
        breakout,
        TrendSignalAction::Enter {
            direction: GridDirection::Long,
            ..
        }
    ));

    // Next bar closes at 104 (above prior 2-bar low 98) -> Hold while Long.
    let hold = eval.push_bar_and_evaluate(
        &closed_bar(360_000, dec!(105), dec!(106), dec!(103), dec!(104)),
        TrendPositionState::Long,
        &mut cooldown,
    );
    assert_eq!(hold, TrendSignalAction::Hold);

    // Drop below prior 2-bar exit low (min(101, 103) = 101) -> Exit!
    let exit = eval.push_bar_and_evaluate(
        &closed_bar(420_000, dec!(104), dec!(104), dec!(99), dec!(100)),
        TrendPositionState::Long,
        &mut cooldown,
    );
    assert!(matches!(exit, TrendSignalAction::Exit { .. }));
}

#[test]
fn dual_ema_enforces_spread_and_cooldown_and_supertrend_stop_modes() {
    let cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        template: TrendTemplateConfig::DualEma {
            fast_period: 2,
            slow_period: 4,
            min_spread_pct: dec!(0.5),
            cooldown_bars: 2,
        },
        atr_period: 3,
        ..Default::default()
    };
    let mut eval = TrendSignalEvaluator::new(cfg).unwrap();
    let mut cooldown = 2usize;

    let bars = [
        closed_bar(0, dec!(100), dec!(100), dec!(99), dec!(99)),
        closed_bar(60_000, dec!(99), dec!(99), dec!(97), dec!(97)),
        closed_bar(120_000, dec!(97), dec!(98), dec!(96), dec!(96)),
        closed_bar(180_000, dec!(96), dec!(96), dec!(95), dec!(95)),
    ];
    for b in bars {
        let _ = eval.push_bar_and_evaluate(&b, TrendPositionState::Flat, &mut cooldown);
    }
    assert_eq!(cooldown, 0);

    // Strong jump crosses EMA(2) above EMA(4) with > 0.5% spread -> Enter Long
    let cross_up = eval.push_bar_and_evaluate(
        &closed_bar(240_000, dec!(95), dec!(112), dec!(95), dec!(112)),
        TrendPositionState::Flat,
        &mut cooldown,
    );
    assert!(matches!(
        cross_up,
        TrendSignalAction::Enter {
            direction: GridDirection::Long,
            ..
        }
    ));

    // Supertrend stop_mode variants comparison: TighterOfBoth picks higher SL for Long.
    let rules = SymbolRules::default();
    let band_cfg = TrendConfig {
        template: TrendTemplateConfig::Supertrend {
            atr_period: 10,
            multiplier: dec!(3),
            stop_mode: SupertrendStopMode::SupertrendBand,
        },
        stop_atr_mult: Some(dec!(2)),
        ..Default::default()
    };
    let tight_cfg = TrendConfig {
        template: TrendTemplateConfig::Supertrend {
            atr_period: 10,
            multiplier: dec!(3),
            stop_mode: SupertrendStopMode::TighterOfBoth,
        },
        stop_atr_mult: Some(dec!(2)),
        ..Default::default()
    };
    // entry=100, atr=3 -> fixed_atr_sl=94; supertrend_band=91 -> TighterOfBoth picks 94, SupertrendBand picks 91.
    assert_eq!(
        compute_initial_stop_price(
            TrendPositionState::Long,
            dec!(100),
            Some(dec!(3)),
            Some(dec!(91)),
            &band_cfg,
            &rules
        ),
        Some(dec!(91))
    );
    assert_eq!(
        compute_initial_stop_price(
            TrendPositionState::Long,
            dec!(100),
            Some(dec!(3)),
            Some(dec!(91)),
            &tight_cfg,
            &rules
        ),
        Some(dec!(94))
    );
}

#[test]
fn fixed_risk_atr_computes_exact_qty_and_respects_max_position_cap() {
    let rules = SymbolRules::default();
    let mut cfg = TrendConfig {
        sizing: TrendSizingMode::FixedRiskAtr {
            risk_usdc: dec!(50),
            atr_period: 14,
            stop_atr_mult: dec!(2),
            max_position_usdc: dec!(600),
        },
        max_position_usdc: Some(dec!(500)),
        ..Default::default()
    };
    // risk=50, atr=5, mult=2 => stop_dist=10 => raw_qty=5 => raw_notional=500 at price 100.
    let qty = compute_entry_quantity(dec!(100), Some(dec!(5)), &cfg, &rules).unwrap();
    assert_eq!(qty, dec!(5));

    // Smaller ATR (atr=1 => stop_dist=2 => raw_qty=25 => notional=2500), clamped by max_position_usdc=500 -> qty=5.
    let clamped = compute_entry_quantity(dec!(100), Some(dec!(1)), &cfg, &rules).unwrap();
    assert_eq!(clamped, dec!(5));

    // Also verifies debounce never loosens stop loss and enforces minimum improvement.
    assert!(!should_move_stop_loss(
        TrendPositionState::Long,
        Some(dec!(95)),
        dec!(94),
        Some(dec!(2)),
        dec!(0.5)
    ));
    assert!(!should_move_stop_loss(
        TrendPositionState::Long,
        Some(dec!(95)),
        dec!(95.1),
        Some(dec!(2)),
        dec!(0.5)
    ));
    assert!(should_move_stop_loss(
        TrendPositionState::Long,
        Some(dec!(95)),
        dec!(95.6),
        Some(dec!(2)),
        dec!(0.5)
    ));
    cfg.max_position_usdc = None;
    assert_eq!(
        compute_entry_quantity(dec!(100), None, &cfg, &rules),
        None,
        "FixedRiskAtr requires ready ATR"
    );
}

#[tokio::test]
async fn paper_cta_trailing_stop_debounce_exit_and_hard_stop_loss() {
    let t_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        template: TrendTemplateConfig::Donchian {
            entry_period: 2,
            exit_period: 2,
            filter_ema_period: None,
        },
        sizing: TrendSizingMode::FixedNotional {
            order_usdc: dec!(200),
        },
        atr_period: 2,
        stop_atr_mult: Some(dec!(2)),
        trailing_activation_pct: Some(dec!(2)),
        trailing_callback_pct: Some(dec!(1)),
        trailing_atr_mult: None,
        sl_update_debounce_pct: dec!(0.2),
        max_position_usdc: Some(dec!(1000)),
        min_liquidation_distance_pct: None,
        ..Default::default()
    };
    let app_cfg = test_trend_app_config("SOLUSDC", t_cfg, false);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    // Unclosed bar is strictly ignored.
    let mut unclosed = closed_bar(0, dec!(100), dec!(120), dec!(99), dec!(115));
    unclosed.is_closed = false;
    engine.handle_kline_bar(unclosed).await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);

    // Warmup 2 bars at 100
    engine
        .handle_kline_bar(closed_bar(0, dec!(100), dec!(101), dec!(99), dec!(100)))
        .await;
    engine
        .handle_kline_bar(closed_bar(
            60_000,
            dec!(100),
            dec!(101),
            dec!(99),
            dec!(100),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);

    // Closed bar breakout at 105 -> Long opens with initial ATR SL
    set_mark_price(&state, "SOLUSDC", dec!(105)).await;
    engine
        .handle_kline_bar(closed_bar(
            120_000,
            dec!(100),
            dec!(105),
            dec!(100),
            dec!(105),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);
    let init_sl = engine.rt.stop_loss_price.unwrap();
    assert!(init_sl < dec!(105));

    // Mark climbs +5% to 110 -> trailing activates (110 * 0.99 = 108.9)
    set_mark_price(&state, "SOLUSDC", dec!(110)).await;
    engine.step_on_mark_price("SOLUSDC", dec!(110), true).await;
    let trail_sl = engine.rt.trailing_stop_price.unwrap();
    assert!(trail_sl >= dec!(108));

    // Pullback touches 108.5 <= trailing stop -> exits with profit
    set_mark_price(&state, "SOLUSDC", dec!(108.5)).await;
    engine
        .step_on_mark_price("SOLUSDC", dec!(108.5), true)
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);
    assert!(state.position.read().await.size.is_zero());

    // Now test hard SL path via fresh bar entry then steep drop below SL.
    engine
        .handle_kline_bar(closed_bar(
            180_000,
            dec!(108),
            dec!(109),
            dec!(108),
            dec!(108),
        ))
        .await;
    engine
        .handle_kline_bar(closed_bar(
            240_000,
            dec!(108),
            dec!(115),
            dec!(108),
            dec!(115),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);
    let sl2 = engine.rt.stop_loss_price.unwrap();
    let drop_px = sl2 - dec!(1);
    set_mark_price(&state, "SOLUSDC", drop_px).await;
    engine.step_on_mark_price("SOLUSDC", drop_px, true).await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);
    assert!(state.position.read().await.size.is_zero());
}

#[tokio::test]
async fn failed_reverse_close_retains_paper_position_and_stop_until_retry() {
    let dir = crate::test_support::TempTestDir::new("trend-close");
    let path = dir.join("close.db");
    let cfg = test_trend_app_config("SOLUSDC", TrendConfig::default(), false);
    let (mut engine, state, _tx) =
        build_test_engine(cfg, Arc::new(Database::open(&path).unwrap()), None);
    *state.status.write().await = BotStatus::Running;
    set_mark_price(&state, "SOLUSDC", dec!(95)).await;
    engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(1),
        None,
        Some(dec!(90)),
        "开仓".into(),
    );
    state.position.write().await.size = dec!(1);
    state.position.write().await.entry_price = dec!(100);
    engine.refresh_paper_stop_order("SOLUSDC");
    let stop = engine
        .paper_stop_order
        .as_ref()
        .unwrap()
        .client_algo_id
        .clone();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_fill BEFORE INSERT ON trades BEGIN SELECT RAISE(ABORT, 'rejected'); END;").unwrap();
    engine
        .execute_signal_action(
            TrendSignalAction::ReverseFlip {
                to: GridDirection::Short,
                reason: "反手".into(),
            },
            dec!(95),
        )
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);
    assert_eq!(state.position.read().await.size, dec!(1));
    assert_eq!(
        engine.paper_stop_order.as_ref().unwrap().client_algo_id,
        stop
    );
    assert_eq!(*state.status.read().await, BotStatus::Paused);
    conn.execute_batch("DROP TRIGGER reject_fill").unwrap();
    let (reply, result) = tokio::sync::oneshot::channel();
    engine
        .handle_control_action(BotControlAction::CloseRound {
            expected_mode: TradingMode::Paper,
            reply,
        })
        .await;
    result.await.unwrap().unwrap();
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);
    assert!(state.position.read().await.size.is_zero());
    assert!(engine.paper_stop_order.is_none());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM trades", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn failed_runtime_save_keeps_published_snapshot_and_can_retry() {
    let dir = crate::test_support::TempTestDir::new("trend-runtime");
    let path = dir.join("runtime.db");
    let cfg = test_trend_app_config("SOLUSDC", TrendConfig::default(), false);
    let (mut engine, state, _tx) =
        build_test_engine(cfg, Arc::new(Database::open(&path).unwrap()), None);
    engine.save_runtime_state().await.unwrap();
    let prior = serde_json::to_value(&*state.strategy_runtime.read().await).unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_runtime BEFORE INSERT ON strategy_runtime_state BEGIN SELECT RAISE(ABORT, 'rejected'); END;").unwrap();
    *state.status.write().await = BotStatus::Running;
    engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(1),
        None,
        Some(dec!(90)),
        "开仓".into(),
    );
    engine.rt.active_stop_algo_id = Some(42);
    assert!(engine.save_runtime_state().await.is_err());
    assert_eq!(*state.status.read().await, BotStatus::Paused);
    assert_eq!(
        serde_json::to_value(&*state.strategy_runtime.read().await).unwrap(),
        prior
    );
    conn.execute_batch("DROP TRIGGER reject_runtime").unwrap();
    let guard = state.config.write().await;
    let mut save = Box::pin(engine.save_runtime_state());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut save)
            .await
            .is_err()
    );
    drop(guard);
    save.await.unwrap();
    engine.rt.active_stop_algo_id = None;
    engine
        .load_runtime_state_from_db(&TrendConfig::default())
        .await
        .unwrap();
    assert_eq!(engine.rt.active_stop_algo_id, Some(42));
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);
    conn.execute(
        "UPDATE strategy_runtime_state SET state_json = 'broken'",
        [],
    )
    .unwrap();
    assert!(engine
        .load_runtime_state_from_db(&TrendConfig::default())
        .await
        .is_err());
    engine.reconcile_initial_pause().await;
    assert!(engine.save_runtime_state().await.is_err());
    let persisted: String = conn
        .query_row("SELECT state_json FROM strategy_runtime_state", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(persisted, "broken");
}

#[tokio::test]
async fn both_direction_reverse_flip_closes_before_open_and_aborts_on_close_failure() {
    let t_cfg = TrendConfig {
        direction: TrendDirectionMode::Both,
        template: TrendTemplateConfig::Donchian {
            entry_period: 2,
            exit_period: 2,
            filter_ema_period: None,
        },
        sizing: TrendSizingMode::FixedNotional {
            order_usdc: dec!(200),
        },
        atr_period: 2,
        ..Default::default()
    };
    let app_cfg = test_trend_app_config("SOLUSDC", t_cfg.clone(), false);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    engine
        .handle_kline_bar(closed_bar(0, dec!(100), dec!(102), dec!(98), dec!(100)))
        .await;
    engine
        .handle_kline_bar(closed_bar(
            60_000,
            dec!(100),
            dec!(102),
            dec!(98),
            dec!(100),
        ))
        .await;
    set_mark_price(&state, "SOLUSDC", dec!(105)).await;
    engine
        .handle_kline_bar(closed_bar(
            120_000,
            dec!(100),
            dec!(105),
            dec!(100),
            dec!(105),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);

    // Stabilize channel then drop below prior 2-bar lower -> ReverseFlip Long -> Short!
    engine
        .handle_kline_bar(closed_bar(
            180_000,
            dec!(105),
            dec!(105),
            dec!(102),
            dec!(103),
        ))
        .await;
    set_mark_price(&state, "SOLUSDC", dec!(96)).await;
    engine
        .handle_kline_bar(closed_bar(
            240_000,
            dec!(103),
            dec!(103),
            dec!(95),
            dec!(96),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Short);
    assert!(state.position.read().await.size < Decimal::ZERO);

    // Simulate failed close in Live mode: Mock server returns error on closing MARKET order -> must abort opening!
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
            "/fapi/v1/positionRisk",
            get(|| async {
                Json(json!([
                    {"symbol": "SOLUSDC", "positionAmt": "2.0", "entryPrice": "100", "markPrice": "98", "unRealizedProfit": "-4", "liquidationPrice": "0", "leverage": "5", "positionSide": "LONG"}
                ]))
            }),
        )
        .route(
            "/fapi/v1/account",
            get(|| async {
                Json(json!({"assets": [{"asset": "USDC", "walletBalance": "1000", "availableBalance": "900", "marginBalance": "996", "unrealizedProfit": "-4"}]}))
            }),
        )
        .route("/fapi/v1/openAlgoOrders", get(|| async { Json(json!([])) }))
        .route(
            "/fapi/v1/order",
            post(|| async { (StatusCode::BAD_REQUEST, Json(json!({"code": -1000, "msg": "fail close"}))) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let live_cfg = test_trend_app_config("SOLUSDC", t_cfg, true);
    let (mut live_engine, live_state, _tx2) = build_test_engine(
        live_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        Some(base_url),
    );
    *live_state.status.write().await = BotStatus::Running;
    live_engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(2),
        None,
        None,
        "test".into(),
    );
    let ok = live_engine
        .close_position(
            "SOLUSDC".into(),
            live_state.rules.read().await.clone(),
            false,
            dec!(98),
            crate::telegram::TrendEventKind::ReverseFlip,
            "flip close",
        )
        .await;
    assert!(
        !ok,
        "Failed close must return false so reverse open is aborted"
    );
    assert_eq!(live_engine.rt.position_state, TrendPositionState::Long);
    server.abort();
}

#[tokio::test]
async fn post_resume_anti_chase_dedup_hot_config_lock_and_close_round() {
    let t_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        template: TrendTemplateConfig::Donchian {
            entry_period: 2,
            exit_period: 2,
            filter_ema_period: None,
        },
        sizing: TrendSizingMode::FixedNotional {
            order_usdc: dec!(200),
        },
        atr_period: 2,
        ..Default::default()
    };
    let app_cfg = test_trend_app_config("SOLUSDC", t_cfg.clone(), false);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg.clone(), db.clone(), None);
    engine.initialize().await.unwrap();

    // Pause -> push warmup & closed bar -> resume sets post-resume cutoff
    *state.status.write().await = BotStatus::Paused;
    engine
        .handle_kline_bar(closed_bar(0, dec!(100), dec!(101), dec!(99), dec!(100)))
        .await;
    engine
        .handle_kline_bar(closed_bar(
            60_000,
            dec!(100),
            dec!(101),
            dec!(99),
            dec!(100),
        ))
        .await;
    assert!(engine.rt.ignore_signals_until_close_ms.is_some());

    // Force status Running and verify bar <= ignore cutoff skips entry (anti-chase).
    let now_close = Utc::now().timestamp_millis() + 60_000;
    *state.status.write().await = BotStatus::Running;
    engine.rt.ignore_signals_until_close_ms = Some(now_close);
    engine
        .handle_kline_bar(closed_bar(
            now_close - 60_000,
            dec!(100),
            dec!(120),
            dec!(100),
            dec!(120),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);

    // Dedup rejects same or older close_time_ms
    let prev_close = engine.rt.last_processed_kline_close_ms.unwrap();
    engine
        .handle_kline_bar(closed_bar(
            prev_close - 60_000,
            dec!(100),
            dec!(130),
            dec!(100),
            dec!(130),
        ))
        .await;
    assert_eq!(engine.rt.last_processed_kline_close_ms, Some(prev_close));

    // Next fresh bar triggers entry cleanly.
    set_mark_price(&state, "SOLUSDC", dec!(125)).await;
    engine
        .handle_kline_bar(closed_bar(
            now_close + 60_000,
            dec!(120),
            dec!(125),
            dec!(120),
            dec!(125),
        ))
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);

    // Hot-config lock: attempting to change template/kline_interval/direction while holding returns Err!
    let mut bad_update = app_cfg.clone();
    let mut bad_t = t_cfg.clone();
    bad_t.kline_interval = "15m".into();
    bad_update.strategy = Some(StrategyConfig::Trend(bad_t));
    assert!(engine
        .apply_config_update(bad_update.clone())
        .await
        .is_err());

    let mut bad_dir = t_cfg.clone();
    bad_dir.direction = TrendDirectionMode::Both;
    bad_update.strategy = Some(StrategyConfig::Trend(bad_dir));
    assert!(engine
        .apply_config_update(bad_update.clone())
        .await
        .is_err());

    let mut bad_tpl = t_cfg.clone();
    bad_tpl.template = TrendTemplateConfig::Supertrend {
        atr_period: 10,
        multiplier: dec!(3),
        stop_mode: SupertrendStopMode::TighterOfBoth,
    };
    bad_update.strategy = Some(StrategyConfig::Trend(bad_tpl));
    assert!(engine.apply_config_update(bad_update).await.is_err());

    // Changing trailing params while holding succeeds!
    let mut good_update = app_cfg;
    let mut good_t = t_cfg;
    good_t.trailing_callback_pct = Some(dec!(0.8));
    good_update.strategy = Some(StrategyConfig::Trend(good_t));
    assert!(engine
        .apply_config_update(good_update.clone())
        .await
        .is_ok());

    // Restart engine from DB recovers position_state & last_processed_kline_close_ms
    let (mut recovered, _state2, _tx2) = build_test_engine(good_update, db, None);
    recovered.initialize().await.unwrap();
    assert_eq!(recovered.rt.position_state, TrendPositionState::Long);
    assert!(recovered.rt.last_processed_kline_close_ms.is_some());

    // CloseRound flattens & pauses cleanly
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    recovered
        .handle_control_action(BotControlAction::CloseRound {
            expected_mode: TradingMode::Paper,
            reply: reply_tx,
        })
        .await;
    reply_rx.await.unwrap().unwrap();
    assert_eq!(recovered.rt.position_state, TrendPositionState::Flat);
    assert_eq!(*recovered.state.status.read().await, BotStatus::Paused);
    let persisted = TrendPersistedState::new(TrendConfig::default());
    assert_eq!(persisted.position_state, TrendPositionState::Flat);
    assert_eq!(StrategyType::Trend.as_str(), "trend");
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
        .route("/fapi/v1/openAlgoOrders", get(|| async { Json(json!([])) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let t_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        stop_atr_mult: Some(dec!(2)),
        ..Default::default()
    };
    let app_cfg = test_trend_app_config("SOLUSDC", t_cfg, true);
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, db, Some(base_url));
    engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(1),
        Some(dec!(5)),
        Some(dec!(90)),
        "entry".into(),
    );
    let rules = state.rules.read().await.clone();

    let fallback = engine
        .sync_live_stop_loss("SOLUSDC", &rules, dec!(89))
        .await
        .unwrap();
    assert!(fallback.is_some());
    assert_eq!(market_hits.load(Ordering::SeqCst), 1);
    server.abort();
}

#[test]
fn dual_ema_pending_cross_waits_for_spread_and_cancels_on_reversal() {
    use super::signals::{TrendSignalAction, TrendSignalEvaluator};
    let cfg = TrendConfig {
        direction: TrendDirectionMode::Both,
        template: TrendTemplateConfig::DualEma {
            fast_period: 2,
            slow_period: 4,
            min_spread_pct: dec!(2.0),
            cooldown_bars: 0,
        },
        atr_period: 2,
        ..Default::default()
    };
    let mut ev = TrendSignalEvaluator::new(cfg).unwrap();
    let mut cd = 0usize;
    let prices = [
        dec!(100),
        dec!(100),
        dec!(100),
        dec!(99),    // fast < slow
        dec!(100.5), // tiny golden cross (spread < 2%) -> queues pending_cross(Long), holds
        dec!(100.8), // still below 2% spread -> stays pending
        dec!(112),   // spread jumps >= 2% -> enters Long and consumes pending_cross
        dec!(115),   // consumed already -> Hold while Flat
    ];
    let mut actions = Vec::new();
    for (i, &px) in prices.iter().enumerate() {
        let act = ev.push_bar_and_evaluate(
            &closed_bar(i as i64 * 60_000, px, px + dec!(1), px - dec!(1), px),
            TrendPositionState::Flat,
            &mut cd,
        );
        actions.push(act);
    }
    assert_eq!(actions[4], TrendSignalAction::Hold);
    assert_eq!(actions[5], TrendSignalAction::Hold);
    assert!(matches!(
        actions[6],
        TrendSignalAction::Enter {
            direction: GridDirection::Long,
            ..
        }
    ));
    assert_eq!(actions[7], TrendSignalAction::Hold);

    // Opposite cross before min_spread_pct cancels pending_cross(Short) -> no delayed Short entry.
    let a_weak_death = ev.push_bar_and_evaluate(
        &closed_bar(8 * 60_000, dec!(103), dec!(103), dec!(100), dec!(101)),
        TrendPositionState::Flat,
        &mut cd,
    );
    // Drop slightly or push immediately back above slow -> if cross back up occurs, Short pending is canceled
    let _ = a_weak_death;
    let a_recover = ev.push_bar_and_evaluate(
        &closed_bar(9 * 60_000, dec!(101), dec!(130), dec!(101), dec!(130)),
        TrendPositionState::Flat,
        &mut cd,
    );
    assert!(!matches!(
        a_recover,
        TrendSignalAction::Enter {
            direction: GridDirection::Short,
            ..
        }
    ));
}

#[test]
fn adx_chop_filter_blocks_enter_and_downgrades_flip_but_allows_exit() {
    use super::signals::{TrendSignalAction, TrendSignalEvaluator};
    let cfg = TrendConfig {
        direction: TrendDirectionMode::Both,
        template: TrendTemplateConfig::Donchian {
            entry_period: 2,
            exit_period: 2,
            filter_ema_period: None,
        },
        atr_period: 2,
        adx_filter: Some(crate::config::AdxFilterConfig {
            period: 3,
            min_adx: dec!(40),
        }),
        ..Default::default()
    };
    let mut ev = TrendSignalEvaluator::new(cfg).unwrap();
    let mut cd = 0usize;

    // Alternating sideways chop keeps ADX well below 40.
    for i in 0..10 {
        let (h, l, c) = if i % 2 == 0 {
            (dec!(102), dec!(99), dec!(101))
        } else {
            (dec!(101), dec!(98), dec!(99))
        };
        let act = ev.push_bar_and_evaluate(
            &closed_bar(i as i64 * 60_000, dec!(100), h, l, c),
            TrendPositionState::Flat,
            &mut cd,
        );
        assert_eq!(act, TrendSignalAction::Hold);
    }
    assert!(ev.snapshot.adx.unwrap() < dec!(40));

    // Even when Flat sees a breakout, low ADX suppresses Enter -> Hold.
    let suppressed_enter = ev.push_bar_and_evaluate(
        &closed_bar(11 * 60_000, dec!(100), dec!(103), dec!(99), dec!(103)),
        TrendPositionState::Flat,
        &mut cd,
    );
    assert_eq!(suppressed_enter, TrendSignalAction::Hold);

    // Low ADX downgrades ReverseFlip -> Exit while already holding Long (never blocks exit!).
    let downgraded = ev.push_bar_and_evaluate(
        &closed_bar(12 * 60_000, dec!(101), dec!(102), dec!(97), dec!(97)),
        TrendPositionState::Long,
        &mut cd,
    );
    assert!(matches!(downgraded, TrendSignalAction::Exit { .. }));

    // Strong monotonic rally lifts ADX >= 40 and allows Enter { Long }.
    let mut entered = false;
    for i in 13..22 {
        let base = dec!(100) + Decimal::from((i - 12) * 8);
        let act = ev.push_bar_and_evaluate(
            &closed_bar(
                i as i64 * 60_000,
                base,
                base + dec!(2),
                base - dec!(1),
                base + dec!(1),
            ),
            TrendPositionState::Flat,
            &mut cd,
        );
        if matches!(
            act,
            TrendSignalAction::Enter {
                direction: GridDirection::Long,
                ..
            }
        ) {
            entered = true;
            break;
        }
    }
    assert!(entered, "expected ADX >= 40 trend breakout to enter Long");
}

#[tokio::test]
async fn trend_engine_global_limit_stale_ticker_idempotence_and_sl_self_heal() {
    // 1. Stale/zero ticker merge preserves fresh mark_price, deterministic trade_id, and global limit blocks open_position.
    let t_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        ..Default::default()
    };
    let mut app_cfg = test_trend_app_config("SOLUSDC", t_cfg, false);
    app_cfg.global_max_position_notional = Some(dec!(50));
    let db = Arc::new(Database::open(":memory:").unwrap());
    let (mut engine, state, _tx) = build_test_engine(app_cfg, Arc::clone(&db), None);
    *state.status.write().await = BotStatus::Running;
    engine.initialize().await.unwrap();

    let now = Utc::now();
    engine
        .handle_ticker_update(TickerInfo {
            symbol: "SOLUSDC".into(),
            last_price: dec!(100),
            mark_price: dec!(101),
            update_time: now,
            mark_update_time: now,
            ..TickerInfo::default()
        })
        .await;
    // Zero/stale update must not wipe out fresh mark_price = 101.
    engine
        .handle_ticker_update(TickerInfo {
            symbol: "SOLUSDC".into(),
            last_price: Decimal::ZERO,
            mark_price: dec!(50),
            update_time: now - chrono::Duration::seconds(120),
            mark_update_time: now - chrono::Duration::seconds(120),
            ..TickerInfo::default()
        })
        .await;
    assert_eq!(state.ticker.read().await.mark_price, dec!(101));

    // Attach global limit blocked by another pair's notional -> open_position skips entry.
    let mut other_cfg = AppConfig::default();
    other_cfg.exchange.symbol = "BTCUSDC".into();
    other_cfg.global_max_position_notional = Some(dec!(50));
    let other_state = AppState::new(other_cfg, db, mpsc::channel(4).0);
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
        state
            .global_position_initialized
            .store(true, Ordering::SeqCst);
        state.global_position_ready.store(true, Ordering::SeqCst);
    }
    let global =
        crate::server::state::GlobalPositionLimit::new(Arc::new(tokio::sync::RwLock::new(vec![
            state.clone(),
            other_state.clone(),
        ])));
    global.membership_ready.store(true, Ordering::SeqCst);
    let _ = state.global_position_limit.set(Arc::downgrade(&global));
    let _ = other_state
        .global_position_limit
        .set(Arc::downgrade(&global));
    assert!(global.check().await);

    let rules = state.rules.read().await.clone();
    engine
        .open_position(
            "SOLUSDC".into(),
            rules,
            true,
            GridDirection::Long,
            dec!(100),
            "被全局风控拦截".into(),
        )
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Flat);

    // 2. sync_cycle self-heals a missing live STOP_MARKET algo order when holding a position.
    let algo_placed = Arc::new(AtomicUsize::new(0));
    let placed_clone = Arc::clone(&algo_placed);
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
                    "positionAmt": "2",
                    "entryPrice": "100",
                    "markPrice": "105",
                    "unRealizedProfit": "10",
                    "liquidationPrice": "50",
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
                    "availableBalance": "900",
                    "totalMarginBalance": "1010",
                    "totalUnrealizedProfit": "10",
                    "assets": [{
                        "asset": "USDC",
                        "walletBalance": "1000",
                        "availableBalance": "900",
                        "marginBalance": "1010",
                        "unrealizedProfit": "10"
                    }]
                }))
            }),
        )
        .route("/fapi/v1/openAlgoOrders", get(|| async { Json(json!([])) }))
        .route(
            "/fapi/v1/algoOrder",
            post(move |Query(q): Query<HashMap<String, String>>| {
                let hits = Arc::clone(&placed_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "algoId": 8888,
                        "clientAlgoId": q.get("clientAlgoId").cloned().unwrap_or_default(),
                        "algoType": "CONDITIONAL",
                        "orderType": "STOP_MARKET",
                        "symbol": "SOLUSDC",
                        "side": "SELL",
                        "positionSide": "LONG",
                        "algoStatus": "NEW",
                        "triggerPrice": q.get("triggerPrice").cloned().unwrap_or_else(|| "90".into())
                    }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let live_cfg = test_trend_app_config(
        "SOLUSDC",
        TrendConfig {
            direction: TrendDirectionMode::Long,
            stop_atr_mult: Some(dec!(2)),
            ..Default::default()
        },
        true,
    );
    let (mut live_engine, live_state, _tx2) = build_test_engine(
        live_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        Some(base_url),
    );
    *live_state.status.write().await = BotStatus::Running;
    set_mark_price(&live_state, "SOLUSDC", dec!(105)).await;
    live_engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(2),
        Some(dec!(5)),
        Some(dec!(90)),
        "entry".into(),
    );

    live_engine.sync_cycle().await;
    assert_eq!(algo_placed.load(Ordering::SeqCst), 1);
    assert_eq!(live_engine.rt.active_stop_algo_id, Some(8888));

    // Deterministic trade_id prevents duplicate persistence on the same order response.
    let resp = crate::exchange::BinanceOrderResponse {
        order_id: 777,
        client_order_id: "te_fixed".into(),
        symbol: "SOLUSDC".into(),
        status: "FILLED".into(),
        price: dec!(100),
        avg_price: Some(dec!(100)),
        orig_qty: dec!(1),
        executed_qty: dec!(1),
        side: "BUY".into(),
        position_side: Some("LONG".into()),
        order_type: "MARKET".into(),
        time_in_force: "GTC".into(),
        update_time: Some(1_700_000_000_000),
    };
    live_engine
        .record_live_trade_from_response(
            "SOLUSDC",
            GridDirection::Long,
            crate::types::OrderSide::Buy,
            &resp,
            dec!(100),
            "开仓",
            None,
        )
        .await;
    live_engine
        .record_live_trade_from_response(
            "SOLUSDC",
            GridDirection::Long,
            crate::types::OrderSide::Buy,
            &resp,
            dec!(100),
            "开仓",
            None,
        )
        .await;
    assert_eq!(live_state.stats.read().await.total_trades, 1);

    server.abort();
}

#[tokio::test]
async fn trend_live_open_completes_submission_guard_and_global_risk_cancel_clears_flags() {
    let app = Router::new()
        .route(
            "/fapi/v1/order",
            post(|| async {
                Json(json!({
                    "orderId": 4242,
                    "clientOrderId": "te_guard_test",
                    "symbol": "SOLUSDC",
                    "status": "FILLED",
                    "price": "100.00",
                    "avgPrice": "100.00",
                    "origQty": "1.00",
                    "executedQty": "1.00",
                    "side": "BUY",
                    "positionSide": "LONG",
                    "type": "MARKET",
                    "timeInForce": "GTC"
                }))
            }),
        )
        .route(
            "/fapi/v1/algoOrder",
            post(|| async {
                Json(json!({
                    "algoId": 9991,
                    "clientAlgoId": "tsl_guard_test",
                    "algoType": "CONDITIONAL",
                    "orderType": "STOP_MARKET",
                    "symbol": "SOLUSDC",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "algoStatus": "NEW",
                    "triggerPrice": "95.00"
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let t_cfg = TrendConfig {
        sizing: TrendSizingMode::FixedNotional {
            order_usdc: dec!(100),
        },
        ..Default::default()
    };
    let live_cfg = test_trend_app_config("SOLUSDC", t_cfg, true);
    let (mut engine, state, _tx) = build_test_engine(
        live_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        Some(base_url),
    );
    *state.status.write().await = BotStatus::Running;
    state.global_position_ready.store(true, Ordering::SeqCst);
    engine.rt.indicators.atr = Some(dec!(2));

    let rules = state.rules.read().await.clone();
    engine
        .open_position(
            "SOLUSDC".into(),
            rules,
            false,
            GridDirection::Long,
            dec!(100),
            "test open".into(),
        )
        .await;
    assert_eq!(engine.rt.position_state, TrendPositionState::Long);
    assert!(
        state.global_position_ready.load(Ordering::SeqCst),
        "live Trend open_position must complete ExchangeSubmissionGuard instead of poisoning global_position_ready"
    );

    // GlobalRiskCancel clears global_cancel_pending and global_cancel_queued cleanly.
    let paper_cfg = test_trend_app_config("SOLUSDC", TrendConfig::default(), false);
    let (mut paper_engine, paper_state, _tx2) = build_test_engine(
        paper_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        None,
    );
    paper_state
        .global_cancel_pending
        .store(true, Ordering::SeqCst);
    paper_state
        .global_cancel_queued
        .store(true, Ordering::SeqCst);
    paper_engine
        .handle_control_action(BotControlAction::GlobalRiskCancel)
        .await;
    assert!(!paper_state.global_cancel_pending.load(Ordering::SeqCst));
    assert!(!paper_state.global_cancel_queued.load(Ordering::SeqCst));

    server.abort();
}

#[tokio::test]
async fn supertrend_band_stop_ratchets_on_closed_bars_without_trailing_config() {
    let st_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        kline_interval: "1h".into(),
        template: TrendTemplateConfig::Supertrend {
            atr_period: 2,
            multiplier: dec!(1.5),
            stop_mode: SupertrendStopMode::SupertrendBand,
        },
        sizing: TrendSizingMode::FixedNotional {
            order_usdc: dec!(200),
        },
        atr_period: 2,
        stop_atr_mult: Some(dec!(3.0)),
        trailing_activation_pct: None,
        trailing_callback_pct: None,
        trailing_atr_mult: None,
        sl_update_debounce_pct: dec!(0.3),
        max_position_usdc: Some(dec!(1000)),
        min_liquidation_distance_pct: None,
        adx_filter: None,
    };

    let mut fixed_cfg = st_cfg.clone();
    fixed_cfg.template = TrendTemplateConfig::Supertrend {
        atr_period: 2,
        multiplier: dec!(1.5),
        stop_mode: SupertrendStopMode::FixedAtrMult,
    };

    let band_app_cfg = test_trend_app_config("SOLUSDC", st_cfg, false);
    let (mut band_engine, band_state, _tx1) = build_test_engine(
        band_app_cfg.clone(),
        Arc::new(Database::open(":memory:").unwrap()),
        None,
    );
    let (mut fixed_engine, fixed_state, _tx2) = build_test_engine(
        test_trend_app_config("SOLUSDC", fixed_cfg, false),
        Arc::new(Database::open(":memory:").unwrap()),
        None,
    );
    *band_state.status.write().await = BotStatus::Running;
    *fixed_state.status.write().await = BotStatus::Running;
    band_engine.runtime_loaded = true;
    fixed_engine.runtime_loaded = true;

    let bars = [
        closed_bar(60_000, dec!(102), dec!(104), dec!(100), dec!(100)),
        closed_bar(120_000, dec!(100), dec!(100), dec!(96), dec!(97)),
        // Flips Supertrend UP and enters Long at 108
        closed_bar(180_000, dec!(97), dec!(109), dec!(97), dec!(108)),
        // Continues rallying -> Hold, Supertrend lower band rises well above entry (108)
        closed_bar(240_000, dec!(108), dec!(118), dec!(108), dec!(117)),
        closed_bar(300_000, dec!(117), dec!(127), dec!(117), dec!(126)),
        closed_bar(360_000, dec!(126), dec!(134), dec!(126), dec!(133)),
    ];

    for b in &bars[..3] {
        band_engine.handle_kline_bar(b.clone()).await;
        fixed_engine.handle_kline_bar(b.clone()).await;
    }
    assert_eq!(band_engine.rt.position_state, TrendPositionState::Long);
    let initial_band_sl = band_engine.rt.stop_loss_price.expect("initial band SL");
    let initial_fixed_sl = fixed_engine.rt.stop_loss_price.expect("initial fixed SL");

    for b in &bars[3..] {
        band_engine.handle_kline_bar(b.clone()).await;
        fixed_engine.handle_kline_bar(b.clone()).await;
    }
    let ratcheted_sl = band_engine.rt.stop_loss_price.expect("ratcheted SL");
    assert!(
        ratcheted_sl > dec!(108) && ratcheted_sl > initial_band_sl,
        "SupertrendBand stop ({ratcheted_sl}) should ratchet above entry (108) and initial SL ({initial_band_sl})"
    );
    assert_eq!(
        band_engine
            .paper_stop_order
            .as_ref()
            .map(|s| s.trigger_price),
        Some(ratcheted_sl)
    );
    assert_eq!(
        fixed_engine.rt.stop_loss_price,
        Some(initial_fixed_sl),
        "FixedAtrMult must keep initial SL unchanged when trailing_* are disabled"
    );

    // Hot-updating trailing_callback_pct or clearing stop_atr_mult while holding in profit
    // must NOT reset or wipe out the already-ratcheted SupertrendBand stop!
    band_engine.rt.trailing_extreme_price = Some(dec!(133));
    let mut hot_cfg = band_app_cfg.clone();
    if let Some(StrategyConfig::Trend(ref mut t)) = hot_cfg.strategy {
        t.stop_atr_mult = None;
        t.trailing_callback_pct = Some(dec!(1.0));
    }
    band_engine
        .apply_config_update(hot_cfg.clone())
        .await
        .unwrap();
    assert_eq!(band_engine.rt.stop_loss_price, Some(ratcheted_sl));
    assert!(band_engine.rt.trailing_stop_price.is_some());

    // Disabling trailing_callback_pct clears trailing_stop_price while preserving ratcheted_sl
    if let Some(StrategyConfig::Trend(ref mut t)) = hot_cfg.strategy {
        t.trailing_callback_pct = None;
    }
    band_engine.apply_config_update(hot_cfg).await.unwrap();
    assert_eq!(band_engine.rt.trailing_stop_price, None);
    assert_eq!(band_engine.rt.stop_loss_price, Some(ratcheted_sl));
    assert_eq!(
        band_engine
            .paper_stop_order
            .as_ref()
            .map(|s| s.trigger_price),
        Some(ratcheted_sl)
    );

    // Intraday wick touching ratcheted_sl triggers immediate paper stop-loss exit in profit!
    band_engine
        .step_on_mark_price("SOLUSDC", ratcheted_sl - dec!(0.5), true)
        .await;
    assert_eq!(band_engine.rt.position_state, TrendPositionState::Flat);
}

#[tokio::test]
async fn live_supertrend_ratchet_rolls_back_stop_price_when_cancel_fails_and_rejects_unknown_dir() {
    use super::signals::compute_supertrend_band_stop_candidate;

    let st_cfg = TrendConfig {
        direction: TrendDirectionMode::Long,
        template: TrendTemplateConfig::Supertrend {
            atr_period: 10,
            multiplier: dec!(3.0),
            stop_mode: SupertrendStopMode::SupertrendBand,
        },
        sl_update_debounce_pct: dec!(0.3),
        ..Default::default()
    };
    let rules = SymbolRules::default();
    assert_eq!(
        compute_supertrend_band_stop_candidate(
            TrendPositionState::Long,
            dec!(120),
            Some(dec!(110)),
            None,
            &st_cfg,
            &rules,
        ),
        None,
        "unknown None supertrend_dir must be rejected"
    );

    let app = Router::new().route(
        "/fapi/v1/algoOrder",
        get(|| async {
            Json(json!({
                "algoId": 777,
                "clientAlgoId": "tsl_existing",
                "symbol": "SOLUSDC",
                "side": "SELL",
                "positionSide": "LONG",
                "orderType": "STOP_MARKET",
                "algoStatus": "NEW",
                "triggerPrice": "95.0"
            }))
        })
        .delete(|| async {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"code": -2011, "msg": "Unknown order sent."})),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let live_cfg = test_trend_app_config("SOLUSDC", st_cfg, true);
    let (mut engine, state, _tx) = build_test_engine(
        live_cfg,
        Arc::new(Database::open(":memory:").unwrap()),
        Some(base_url),
    );
    *state.status.write().await = BotStatus::Running;
    engine.rt.record_open(
        TrendPositionState::Long,
        dec!(100),
        dec!(1),
        Some(dec!(2)),
        Some(dec!(95)),
        "open".into(),
    );
    engine.rt.active_stop_algo_id = Some(777);
    engine.rt.active_stop_client_algo_id = Some("tsl_existing".into());
    engine.rt.indicators.supertrend = Some(dec!(112));
    engine.rt.indicators.supertrend_dir = Some("UP".into());

    engine
        .maybe_ratchet_supertrend_stop("SOLUSDC", &rules, false, dec!(120))
        .await;

    assert_eq!(
        engine.rt.stop_loss_price,
        Some(dec!(95)),
        "stop_loss_price must roll back to 95 when old algo order cancel fails"
    );
    let logs = state.recent_logs.read().await;
    assert!(
        !logs.iter().any(|l| l.message.contains("已同步收紧至")),
        "must not emit premature success log before exchange confirms"
    );
    assert_eq!(*state.status.read().await, BotStatus::Paused);
    server.abort();
}
