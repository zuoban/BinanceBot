pub(crate) mod ladder;
mod orders;
pub(crate) mod state;

#[cfg(test)]
mod tests;

use crate::config::{AppConfig, MartingaleBaseOrderType, StrategyType};
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::{BinanceFuturesClient, NewMarketOrderRequest, NewOrderRequest};
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::exchange::ws::{KlineStreamHub, KlineSubscription, UserDataScope};
use crate::exchange::{BinanceAlgoOrderResponse, BinanceOrderResponse};
use crate::server::state::AppState;
use crate::strategy::core::{
    ExecutionContext, HedgeModeCheckResult, PaperBroker, PaperStopOrder, PnlReconciler,
    RiskGuardEvaluator,
};
use crate::strategy::indicators::{Ema, Rsi};
use crate::strategy::precision::SymbolRules;
use crate::telegram::{MartingaleRoundNotification, MartingaleRoundOutcome};
use crate::types::{
    is_timestamp_fresh, BotControlAction, BotStatus, GridDirection, GridOrder, KlineBar,
    MartingalePhase, OrderPurpose, TickerInfo, TradeRecord, TradingMode, MARKET_PRICE_MAX_AGE_SECS,
};
use anyhow::Result;
use chrono::Utc;
use orders::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::interval;
use tracing::{error, info, warn};

const SAFETY_SYNC_GRACE_EPSILON_FACTOR: Decimal = dec!(0.0001);

pub struct MartingaleTradingEngine {
    core: ExecutionContext,
    state: Arc<AppState>,
    client: Arc<BinanceFuturesClient>,
    account_cache: Arc<AccountCache>,
    kline_hub: Option<Arc<KlineStreamHub>>,
    action_rx: mpsc::Receiver<BotControlAction>,
    ticker_rx: broadcast::Receiver<TickerInfo>,
    market_stream_tx: Option<watch::Sender<String>>,
    user_scope_tx: Option<watch::Sender<UserDataScope>>,
    user_data_rx: Option<watch::Receiver<u64>>,
    kline_sub: Option<KlineSubscription>,
    rsi: Option<Rsi>,
    trend_kline_sub: Option<KlineSubscription>,
    trend_ema: Option<Ema>,
    rt: state::MartingalePersistedState,
    paper_stop_order: Option<PaperStopOrder>,
    pnl_reconciler: PnlReconciler,
    rules_loaded_symbol: Option<String>,
    last_tick_persist_at: Option<std::time::Instant>,
    sync_interval_secs: u64,
    sync_interval_changed: bool,
    closing_in_flight: bool,
}

async fn recv_kline_bar(sub: &mut Option<KlineSubscription>) -> Option<KlineBar> {
    let Some(subscription) = sub.as_mut() else {
        return std::future::pending().await;
    };
    loop {
        match subscription.rx.recv().await {
            Ok(bar) => return Some(bar),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

async fn recv_user_data_wakeup(rx: &mut Option<watch::Receiver<u64>>) -> bool {
    let Some(receiver) = rx.as_mut() else {
        return std::future::pending().await;
    };
    receiver.changed().await.is_ok()
}

impl MartingaleTradingEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_caches(
        state: Arc<AppState>,
        client: Arc<BinanceFuturesClient>,
        action_rx: mpsc::Receiver<BotControlAction>,
        ticker_rx: broadcast::Receiver<TickerInfo>,
        account_cache: Arc<AccountCache>,
        position_cache: Arc<PositionCache>,
        market_cache: Arc<MarketCache>,
        kline_hub: Option<Arc<KlineStreamHub>>,
    ) -> Self {
        let initial_cfg = state
            .config
            .try_read()
            .ok()
            .and_then(|c| c.martingale_config().cloned())
            .unwrap_or_default();
        let sync_interval_secs = state
            .config
            .try_read()
            .map_or(3, |c| c.exchange.sync_interval_secs.max(1));
        let core = ExecutionContext::new(
            state.clone(),
            account_cache.clone(),
            position_cache.clone(),
            market_cache.clone(),
        );
        Self {
            core,
            state,
            client,
            account_cache,
            kline_hub,
            action_rx,
            ticker_rx,
            market_stream_tx: None,
            user_scope_tx: None,
            user_data_rx: None,
            kline_sub: None,
            rsi: None,
            trend_kline_sub: None,
            trend_ema: None,
            rt: state::MartingalePersistedState::new(initial_cfg),
            paper_stop_order: None,
            pnl_reconciler: PnlReconciler::default(),
            rules_loaded_symbol: None,
            last_tick_persist_at: None,
            sync_interval_secs,
            sync_interval_changed: false,
            closing_in_flight: false,
        }
    }

    pub(crate) fn set_market_stream_tx(&mut self, tx: watch::Sender<String>) {
        self.market_stream_tx = Some(tx);
    }

    pub(crate) fn set_user_data_channels(
        &mut self,
        scope_tx: watch::Sender<UserDataScope>,
        data_rx: watch::Receiver<u64>,
    ) {
        self.user_scope_tx = Some(scope_tx);
        self.user_data_rx = Some(data_rx);
    }

    async fn setup_kline_subscription(&mut self) {
        self.kline_sub = None;
        self.rsi = None;
        self.trend_kline_sub = None;
        self.trend_ema = None;

        let rsi_filter = self.rt.active_round_config.entry_rsi.clone();
        if rsi_filter.is_none() {
            self.rt.last_rsi = None;
            self.rt.last_rsi_kline_close_ms = None;
        }
        let ema_filter = self.rt.active_round_config.trend_ema_filter.clone();
        if ema_filter.is_none() {
            self.rt.last_trend_ema = None;
            self.rt.last_trend_close = None;
        }
        let needs_cooldown_clock = ema_filter.is_none()
            && rsi_filter.is_none()
            && self.rt.active_round_config.stop_loss_cooldown_bars > 0;
        if rsi_filter.is_none() && ema_filter.is_none() && !needs_cooldown_clock {
            return;
        }

        let (symbol, is_paper) = {
            let cfg = self.state.config.read().await;
            (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
        };
        let rest_client = (!is_paper).then(|| self.client.clone()).or_else(|| {
            // Public Binance /fapi/v1/klines also works without credentials for paper warmup.
            Some(Arc::clone(&self.client))
        });

        if let Some(rsi_cfg) = rsi_filter {
            if let Ok(mut indicator) = Rsi::new(rsi_cfg.period) {
                if let Some(hub) = &self.kline_hub {
                    match hub
                        .subscribe(
                            &symbol,
                            &rsi_cfg.interval,
                            rest_client.clone(),
                            rsi_cfg.period + 20,
                        )
                        .await
                    {
                        Ok(sub) => {
                            for bar in &sub.cached_bars {
                                if bar.is_closed {
                                    if let Some(val) = indicator.update(bar.close) {
                                        self.rt.last_rsi = Some(val);
                                    }
                                    self.rt.last_rsi_kline_close_ms = Some(bar.close_time_ms);
                                }
                            }
                            self.rsi = Some(indicator);
                            self.kline_sub = Some(sub);
                        }
                        Err(err) => {
                            warn!(%symbol, interval = %rsi_cfg.interval, %err, "订阅马丁 RSI K 线流失败");
                            self.rsi = Some(indicator);
                        }
                    }
                } else {
                    self.rsi = Some(indicator);
                }
            }
        }

        if let Some(ema_cfg) = ema_filter {
            if let Ok(mut ema) = Ema::new(ema_cfg.period) {
                if let Some(hub) = &self.kline_hub {
                    let warmup = ema_cfg.period.saturating_mul(2).max(ema_cfg.period + 20);
                    match hub
                        .subscribe(&symbol, &ema_cfg.interval, rest_client, warmup)
                        .await
                    {
                        Ok(sub) => {
                            for bar in &sub.cached_bars {
                                if bar.is_closed {
                                    if let Some(val) = ema.update(bar.close) {
                                        self.rt.last_trend_ema = Some(val);
                                    }
                                    self.rt.last_trend_close = Some(bar.close);
                                    self.rt.last_trend_kline_close_ms = Some(bar.close_time_ms);
                                }
                            }
                            self.trend_ema = Some(ema);
                            self.trend_kline_sub = Some(sub);
                        }
                        Err(err) => {
                            warn!(%symbol, interval = %ema_cfg.interval, %err, "订阅马丁趋势 EMA K 线流失败");
                            self.trend_ema = Some(ema);
                        }
                    }
                } else {
                    self.trend_ema = Some(ema);
                }
            }
        } else if needs_cooldown_clock {
            if let Some(hub) = &self.kline_hub {
                match hub.subscribe(&symbol, "15m", rest_client, 1).await {
                    Ok(sub) => {
                        self.trend_kline_sub = Some(sub);
                    }
                    Err(err) => {
                        warn!(%symbol, %err, "订阅马丁冷却计数 K 线流失败");
                    }
                }
            }
        }
    }

    pub(crate) async fn initialize(&mut self) -> Result<()> {
        let cfg = self.state.config.read().await.clone();
        let m_cfg = cfg.martingale_config().cloned().unwrap_or_default();
        self.load_runtime_state_from_db(&m_cfg).await?;
        let symbol = cfg.exchange.symbol.clone();

        if cfg.exchange.is_paper() {
            if let Ok(info) = self.client.get_exchange_info(Some(&symbol)).await {
                if let Some(rules) = SymbolRules::from_exchange_info(&info, &symbol) {
                    *self.state.rules.write().await = rules;
                }
            }
            let rules = self.state.rules.read().await.clone();
            self.rehydrate_paper_orders(&symbol, &rules).await;
            self.refresh_paper_stop_order(&symbol, &rules);
            self.setup_kline_subscription().await;
            self.persist_runtime_state().await;
            return Ok(());
        }

        // Live startup reconciliation
        if let Err(err) = self.client.sync_server_time().await {
            warn!(%symbol, %err, "马丁启动同步币安服务器时间失败，继续初始化");
        }
        match self.core.verify_hedge_mode(&self.client, true, true).await {
            HedgeModeCheckResult::Verified => {}
            HedgeModeCheckResult::NotHedgeMode => {
                anyhow::bail!("账户未开启双向持仓模式，实盘马丁策略已暂停");
            }
            HedgeModeCheckResult::Unavailable(detail) => {
                anyhow::bail!("无法确认账户双向持仓模式：{detail}");
            }
        }

        let (rules, pos, _) = self
            .sync_rules_and_leg_position(&symbol, cfg.leg_scope(), false)
            .await?;
        let open_orders = ExecutionContext::filter_open_orders_for_leg(
            self.client.get_open_orders(&symbol).await?,
            cfg.leg_scope(),
        );
        let open_algos: Vec<_> = self
            .client
            .get_open_algo_orders(&symbol)
            .await?
            .into_iter()
            .filter(|a| a.matches_leg(cfg.leg_scope()))
            .collect();

        let pos_qty = pos.size.abs();
        match self.rt.phase {
            MartingalePhase::Idle | MartingalePhase::WaitingEntry => {
                if pos_qty > Decimal::ZERO {
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log(
                            "ERROR",
                            format!(
                                "启动核对发现 {symbol} {} 腿存在未记录马丁持仓 ({})，但本地轮次状态为空闲，已安全暂停等待人工核对",
                                cfg.leg_scope().as_str(),
                                pos_qty.normalize()
                            ),
                        )
                        .await;
                    anyhow::bail!("马丁持仓与本地空闲状态冲突");
                }
            }
            MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit => {
                if pos_qty.is_zero() {
                    // Check if TP or algo SL closed offline while stopped.
                    let settled_offline = self
                        .check_and_handle_offline_exit(&symbol, &rules, &open_orders, &open_algos)
                        .await;
                    if !settled_offline {
                        let _ = self
                            .cancel_open_orders_matching(&symbol, false, true, |_| true)
                            .await;
                        let _ = self.state.pause_trading().await;
                        self.state
                            .add_log(
                                "ERROR",
                                format!("启动核对发现 {symbol} 交易所已空仓但本地轮次仍处于持仓状态，已撤销残留挂单并安全暂停"),
                            )
                            .await;
                        anyhow::bail!("马丁本地持仓状态与交易所零持仓不一致");
                    }
                } else {
                    let diff = (pos_qty - self.rt.position_qty).abs();
                    let tol = rules
                        .step_size
                        .max(self.rt.position_qty * SAFETY_SYNC_GRACE_EPSILON_FACTOR);
                    if diff > tol {
                        let _ = self.state.pause_trading().await;
                        self.state
                            .add_log(
                                "ERROR",
                                format!(
                                    "启动核对发现 {symbol} 持仓数量偏差过大（交易所={}, 本地={}），已安全暂停等待核对",
                                    pos_qty.normalize(),
                                    self.rt.position_qty.normalize()
                                ),
                            )
                            .await;
                        anyhow::bail!("马丁持仓数量偏差超出容差");
                    }
                    self.adopt_open_live_orders(&open_orders).await;
                    let mark = self
                        .resolve_mark_price(&symbol)
                        .await
                        .unwrap_or(pos.mark_price);
                    if let Some(fallback_order) = self
                        .ensure_live_algo_sl_present(&symbol, &rules, mark, &open_algos)
                        .await?
                    {
                        self.handle_live_closing_order(
                            &symbol,
                            fallback_order,
                            MartingaleRoundOutcome::StopLoss,
                            "硬止损",
                        )
                        .await;
                    } else if self.rt.phase == MartingalePhase::ActiveRound
                        && *self.state.status.read().await == BotStatus::Running
                    {
                        // Restore TP and safety orders that may have been canceled during graceful shutdown.
                        self.replenish_safety_and_tp(&symbol, &rules, false).await;
                    }
                }
            }
            MartingalePhase::RoundSettling => {
                if pos_qty.is_zero() {
                    self.rt.reset_for_next_round();
                } else {
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log("WARN", "上次马丁结清尚未完成且仍有持仓，已暂停等待核对")
                        .await;
                }
            }
        }
        self.state
            .global_position_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.state.check_global_position_limit().await;
        self.setup_kline_subscription().await;
        self.persist_runtime_state().await;
        Ok(())
    }

    pub(crate) async fn reconcile_initial_pause(&mut self) {
        if *self.state.status.read().await == BotStatus::Paused {
            let symbol = self.state.config.read().await.exchange.symbol.clone();
            let is_paper = self.state.config.read().await.exchange.is_paper();
            let _ = self
                .cancel_open_orders_matching(&symbol, is_paper, false, is_safety_client_id)
                .await;
            self.persist_runtime_state().await;
        }
    }

    async fn adopt_open_live_orders(&self, open_orders: &[BinanceOrderResponse]) {
        let mut active = self.state.active_orders.write().await;
        active.clear();
        let tracked: HashSet<&str> = self
            .rt
            .active_safety_client_order_ids
            .values()
            .map(String::as_str)
            .chain(self.rt.active_tp_client_order_id.as_deref())
            .chain(self.rt.active_base_client_order_id.as_deref())
            .collect();
        for o in open_orders {
            if tracked.contains(o.client_order_id.as_str()) {
                let purpose = if o.client_order_id.starts_with("mtp_") {
                    OrderPurpose::TakeProfit
                } else {
                    OrderPurpose::Grid
                };
                active.insert(
                    o.client_order_id.clone(),
                    grid_direction_for_limit_order(
                        &o.symbol,
                        &o.client_order_id,
                        order_side_from_str(&o.side),
                        o.price,
                        o.remaining_qty(),
                        Some(o.order_id),
                        purpose,
                        order_role_from_cid(&o.client_order_id),
                    ),
                );
            }
        }
    }

    async fn check_and_handle_offline_exit(
        &mut self,
        symbol: &str,
        _rules: &SymbolRules,
        _open_orders: &[BinanceOrderResponse],
        open_algos: &[BinanceAlgoOrderResponse],
    ) -> bool {
        if let Some(tp_cid) = self.rt.active_tp_client_order_id.clone() {
            if let Ok(Some(ord)) = self.client.lookup_order_by_client_id(symbol, &tp_cid).await {
                if ord.status == "FILLED" && ord.executed_qty > Decimal::ZERO {
                    self.handle_live_closing_order(
                        symbol,
                        ord,
                        MartingaleRoundOutcome::TakeProfit,
                        "固定止盈",
                    )
                    .await;
                    return true;
                }
            }
        }
        if let Some(sl_cid) = self.rt.active_stop_client_algo_id.clone() {
            let still_open = open_algos
                .iter()
                .any(|a| a.client_algo_id == sl_cid && a.is_open());
            if !still_open {
                if let Ok(Some(algo)) = self
                    .client
                    .get_algo_order(symbol, self.rt.active_stop_algo_id, Some(&sl_cid))
                    .await
                {
                    if algo.is_triggered() {
                        let _ = self
                            .cancel_open_orders_matching(symbol, false, false, |_| true)
                            .await;
                        let exit_price = algo
                            .actual_price
                            .filter(|p| *p > Decimal::ZERO)
                            .or(self.rt.avg_entry_price)
                            .unwrap_or(Decimal::ONE);
                        let qty = self.rt.position_qty;
                        let est_pnl = if qty > Decimal::ZERO {
                            self.estimate_round_net_pnl_before_close(exit_price, qty, dec!(0.0005))
                        } else {
                            self.rt.round_realized_pnl - self.rt.round_fees
                        };
                        if qty > Decimal::ZERO {
                            let direction = self.rt.active_round_config.direction;
                            let close_side = direction.closing_side();
                            if let Some(oid) = algo
                                .actual_order_id
                                .as_deref()
                                .and_then(|s| s.parse::<i64>().ok())
                            {
                                self.pnl_reconciler.record_order_id(sl_cid.clone(), oid);
                            }
                            let trade = TradeRecord {
                                strategy_id: Some(self.state.strategy_id().to_string()),
                                strategy_type: Some(StrategyType::Martingale),
                                position_side: Some(direction.leg_str().to_string()),
                                trade_id: format!("live_algo_{}_{}", algo.algo_id, sl_cid),
                                symbol: symbol.to_string(),
                                mode: TradingMode::Live,
                                side: close_side,
                                price: exit_price,
                                quantity: qty,
                                amount_usdc: exit_price.saturating_mul(qty),
                                realized_pnl: Decimal::ZERO,
                                commission: Decimal::ZERO,
                                commission_asset: None,
                                pnl_verified: false,
                                is_maker: false,
                                timestamp: Utc::now(),
                                note: "离线硬止损".to_string(),
                                client_order_id: sl_cid.clone(),
                            };
                            let _ = self
                                .state
                                .record_trade_with_paper_state(
                                    trade,
                                    Some(est_pnl),
                                    None,
                                    None,
                                    None,
                                )
                                .await;
                        }
                        self.settle_round(symbol, false, MartingaleRoundOutcome::StopLoss, est_pnl)
                            .await;
                        return true;
                    }
                }
            }
        }
        false
    }

    async fn rehydrate_paper_orders(&mut self, symbol: &str, rules: &SymbolRules) {
        if self.rt.phase == MartingalePhase::WaitingEntry {
            if self.rt.active_base_client_order_id.is_some() {
                // Resting paper limit base order was not persisted in active_orders;
                // clear stale ID so next tick can evaluate and re-open cleanly without deadlocking.
                self.rt.active_base_client_order_id = None;
            }
            return;
        }
        if !matches!(
            self.rt.phase,
            MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit
        ) {
            return;
        }
        let Some(base_price) = self.rt.base_entry_price else {
            return;
        };
        let open_side = self.rt.active_round_config.direction.opening_side();
        let close_side = self.rt.active_round_config.direction.closing_side();
        let mut active = HashMap::new();

        if self.rt.phase == MartingalePhase::ActiveRound {
            if let Ok(ladder) =
                ladder::build_safety_ladder(base_price, &self.rt.active_round_config, rules)
            {
                for (idx, cid) in &self.rt.active_safety_client_order_ids {
                    if let Some(plan) = ladder.iter().find(|p| p.index == *idx) {
                        let mut ord = grid_direction_for_limit_order(
                            symbol,
                            cid,
                            open_side,
                            plan.price,
                            plan.quantity,
                            None,
                            OrderPurpose::Grid,
                            format!("安全单 #{idx}"),
                        );
                        ord.order_id = Some(rand::random::<i64>().saturating_abs());
                        active.insert(cid.clone(), ord);
                    }
                }
            }
            if let (Some(tp_cid), Some(avg)) = (
                self.rt.active_tp_client_order_id.as_ref(),
                self.rt.avg_entry_price,
            ) {
                let tp_price =
                    ladder::compute_take_profit_price(avg, &self.rt.active_round_config, rules);
                if tp_price > Decimal::ZERO && self.rt.position_qty > Decimal::ZERO {
                    let mut ord = grid_direction_for_limit_order(
                        symbol,
                        tp_cid,
                        close_side,
                        tp_price,
                        self.rt.position_qty,
                        None,
                        OrderPurpose::TakeProfit,
                        "固定止盈".to_string(),
                    );
                    ord.order_id = Some(rand::random::<i64>().saturating_abs());
                    active.insert(tp_cid.clone(), ord);
                }
            }
        }
        *self.state.active_orders.write().await = active;
    }

    pub(crate) async fn run(mut self) {
        let mut sync_timer = interval(Duration::from_secs(self.sync_interval_secs.max(1)));
        sync_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            if self.sync_interval_changed {
                self.sync_interval_changed = false;
                sync_timer = interval(Duration::from_secs(self.sync_interval_secs.max(1)));
                sync_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            }
            tokio::select! {
                biased;
                action = self.action_rx.recv() => {
                    let Some(action) = action else { break; };
                    let shutdown = matches!(action, BotControlAction::Shutdown { .. });
                    self.handle_control_action(action).await;
                    if shutdown {
                        break;
                    }
                }
                bar = recv_kline_bar(&mut self.kline_sub) => {
                    if let Some(bar) = bar {
                        self.handle_kline_bar(bar).await;
                    }
                }
                trend_bar = recv_kline_bar(&mut self.trend_kline_sub) => {
                    if let Some(bar) = trend_bar {
                        self.handle_trend_kline_bar(bar).await;
                    }
                }
                res = self.ticker_rx.recv() => {
                    match res {
                        Ok(ticker) => self.handle_ticker_update(ticker).await,
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                ok = recv_user_data_wakeup(&mut self.user_data_rx) => {
                    if ok {
                        self.sync_cycle().await;
                    }
                }
                _ = sync_timer.tick() => {
                    self.sync_cycle().await;
                }
            }
        }
        info!(
            strategy_id = self.state.strategy_id(),
            "马丁格尔策略引擎已退出"
        );
    }

    async fn resolve_mark_price(&self, symbol: &str) -> Option<Decimal> {
        let mark = self.state.ticker.read().await.mark_price;
        if mark > Decimal::ZERO {
            return Some(mark);
        }
        self.client.get_mark_price(symbol).await.ok()
    }

    async fn handle_kline_bar(&mut self, bar: KlineBar) {
        if !bar.is_closed {
            return;
        }
        if self
            .rt
            .last_rsi_kline_close_ms
            .is_some_and(|prev| bar.close_time_ms <= prev)
        {
            return;
        }
        self.rt.last_rsi_kline_close_ms = Some(bar.close_time_ms);
        if let Some(rsi) = self.rsi.as_mut() {
            let value = rsi.update(bar.close);
            self.rt.last_rsi = value;
        }
        if self.trend_kline_sub.is_none() && self.rt.cooldown_remaining_bars > 0 {
            self.rt.cooldown_remaining_bars = self.rt.cooldown_remaining_bars.saturating_sub(1);
        }
        self.persist_runtime_state().await;

        if *self.state.status.read().await != BotStatus::Running {
            return;
        }
        if matches!(
            self.rt.phase,
            MartingalePhase::Idle | MartingalePhase::WaitingEntry
        ) && self.entry_filters_allow_open(Some(bar.close))
        {
            self.try_open_round().await;
        }
    }

    async fn handle_trend_kline_bar(&mut self, bar: KlineBar) {
        if !bar.is_closed {
            return;
        }
        if self
            .rt
            .last_trend_kline_close_ms
            .is_some_and(|prev| bar.close_time_ms <= prev)
        {
            return;
        }
        self.rt.last_trend_kline_close_ms = Some(bar.close_time_ms);
        self.rt.last_trend_close = Some(bar.close);
        if let Some(ema) = self.trend_ema.as_mut() {
            if let Some(val) = ema.update(bar.close) {
                self.rt.last_trend_ema = Some(val);
            }
        }
        if self.rt.cooldown_remaining_bars > 0 {
            self.rt.cooldown_remaining_bars = self.rt.cooldown_remaining_bars.saturating_sub(1);
        }
        self.persist_runtime_state().await;

        if *self.state.status.read().await != BotStatus::Running {
            return;
        }
        if matches!(
            self.rt.phase,
            MartingalePhase::Idle | MartingalePhase::WaitingEntry
        ) && self.entry_filters_allow_open(Some(bar.close))
        {
            self.try_open_round().await;
        }
    }

    fn entry_filters_allow_open(&self, mark_price: Option<Decimal>) -> bool {
        if self.rt.cooldown_remaining_bars > 0 {
            return false;
        }
        if let Some(filter) = &self.rt.active_round_config.entry_rsi {
            let Some(rsi) = self.rt.last_rsi else {
                return false;
            };
            let rsi_ok = match self.rt.active_round_config.direction {
                GridDirection::Long => rsi < filter.threshold,
                GridDirection::Short => rsi > filter.threshold,
            };
            if !rsi_ok {
                return false;
            }
        }
        if self.rt.active_round_config.trend_ema_filter.is_some() {
            let Some(ema) = self.rt.last_trend_ema else {
                return false;
            };
            let Some(price) = mark_price.or(self.rt.last_trend_close) else {
                return false;
            };
            let trend_ok = match self.rt.active_round_config.direction {
                GridDirection::Long => price > ema,
                GridDirection::Short => price < ema,
            };
            if !trend_ok {
                return false;
            }
        }
        true
    }

    async fn handle_ticker_update(&mut self, ticker_update: TickerInfo) {
        let (symbol, is_paper) = {
            let cfg = self.state.config.read().await;
            (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
        };
        if ticker_update.symbol != symbol {
            return;
        }
        {
            let now = Utc::now();
            let mut ticker = self.state.ticker.write().await;
            if ticker_update.last_price > Decimal::ZERO
                && is_timestamp_fresh(ticker_update.update_time, now, MARKET_PRICE_MAX_AGE_SECS)
            {
                ticker.last_price = ticker_update.last_price;
                ticker.update_time = ticker_update.update_time;
            }
            if ticker_update.mark_price > Decimal::ZERO
                && is_timestamp_fresh(
                    ticker_update.mark_update_time,
                    now,
                    MARKET_PRICE_MAX_AGE_SECS,
                )
            {
                ticker.mark_price = ticker_update.mark_price;
                ticker.mark_update_time = ticker_update.mark_update_time;
            }
            ticker.symbol = ticker_update.symbol.clone();
        }
        if is_paper {
            PaperBroker::update_valuation(&self.state).await;
        }
        if *self.state.status.read().await != BotStatus::Running {
            return;
        }
        let mark_price = {
            let t = self.state.ticker.read().await;
            if t.mark_price_is_fresh(Utc::now()) {
                t.mark_price
            } else if t.last_price > Decimal::ZERO && t.prices_are_fresh(Utc::now()) {
                t.last_price
            } else {
                return;
            }
        };

        // Risk check (max_position_usdc & liquidation distance): cancel safety orders if breached, preserve TP & SL.
        self.enforce_opening_risk_guards(mark_price, is_paper).await;

        if is_paper {
            self.step_paper_on_mark_price(&symbol, mark_price).await;
        } else {
            self.step_live_on_mark_price(&symbol, mark_price).await;
        }
    }

    async fn enforce_opening_risk_guards(&mut self, mark_price: Decimal, is_paper: bool) {
        if !matches!(
            self.rt.phase,
            MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit
        ) {
            return;
        }
        let symbol = self.state.config.read().await.exchange.symbol.clone();
        let pos = self.state.position.read().await.clone();
        let cfg = &self.rt.active_round_config;
        let liq_too_close = RiskGuardEvaluator::liquidation_too_close(
            pos.size,
            mark_price,
            pos.liquidation_price,
            cfg.min_liquidation_distance_pct,
        );
        let cap_exceeded = cfg
            .max_position_usdc
            .is_some_and(|cap| pos.size.abs().saturating_mul(mark_price) >= cap);
        if (liq_too_close || cap_exceeded) && !self.rt.active_safety_client_order_ids.is_empty() {
            let reason = if liq_too_close {
                "强平距离保护触发：已撤除未成交安全单，保留止盈与硬止损单"
            } else {
                "达到最大持仓上限：已撤除未成交安全单，保留止盈与硬止损单"
            };
            self.cancel_open_orders_matching(&symbol, is_paper, false, is_safety_client_id)
                .await;
            self.state.add_log("WARN", reason).await;
            self.persist_runtime_state().await;
        }
    }

    async fn step_paper_on_mark_price(&mut self, symbol: &str, mark_price: Decimal) {
        // 1. Check hard STOP_MARKET trigger first
        if let Some(stop) = self.paper_stop_order.as_ref() {
            if stop.is_triggered(mark_price) {
                let stop_cid = stop.client_algo_id.clone();
                let close_side = stop.close_side;
                let qty = self.state.position.read().await.size.abs();
                self.cancel_open_orders_matching(symbol, true, true, |_| true)
                    .await;
                if qty > Decimal::ZERO {
                    let realized_est =
                        self.estimate_round_net_pnl_before_close(mark_price, qty, dec!(0.0005));
                    if let Some((pnl, fee)) = self
                        .simulate_paper_fill_and_record(
                            symbol,
                            close_side,
                            mark_price,
                            qty,
                            &stop_cid,
                            false,
                            "硬止损",
                            Some(realized_est),
                        )
                        .await
                    {
                        self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                        self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                    }
                }
                let net_pnl = self.rt.round_realized_pnl - self.rt.round_fees;
                self.settle_round(symbol, true, MartingaleRoundOutcome::StopLoss, net_pnl)
                    .await;
                return;
            }
        }

        // 2. Trailing TP activation & callback check
        if self.rt.phase == MartingalePhase::ActiveRound {
            if let (Some(_callback), Some(avg)) = (
                self.rt.active_round_config.trailing_tp_callback_pct,
                self.rt.avg_entry_price,
            ) {
                let rules = self.state.rules.read().await.clone();
                let tp_price =
                    ladder::compute_take_profit_price(avg, &self.rt.active_round_config, &rules);
                if ladder::take_profit_activated(
                    mark_price,
                    tp_price,
                    self.rt.active_round_config.direction,
                ) {
                    self.activate_trailing_take_profit(symbol, true, mark_price)
                        .await;
                }
            }
        }
        if self.rt.phase == MartingalePhase::TrailingTakeProfit {
            self.update_trailing_peak(mark_price);
            if let (Some(extreme), Some(callback)) = (
                self.rt.trailing_extreme_price,
                self.rt.active_round_config.trailing_tp_callback_pct,
            ) {
                if ladder::trailing_callback_triggered(
                    mark_price,
                    extreme,
                    self.rt.active_round_config.direction,
                    callback,
                ) {
                    let close_cid = close_client_id();
                    let close_side = self.rt.active_round_config.direction.closing_side();
                    let qty = self.state.position.read().await.size.abs();
                    self.cancel_open_orders_matching(symbol, true, true, |_| true)
                        .await;
                    if qty > Decimal::ZERO {
                        let est =
                            self.estimate_round_net_pnl_before_close(mark_price, qty, dec!(0.0005));
                        if let Some((pnl, fee)) = self
                            .simulate_paper_fill_and_record(
                                symbol,
                                close_side,
                                mark_price,
                                qty,
                                &close_cid,
                                false,
                                "追踪止盈",
                                Some(est),
                            )
                            .await
                        {
                            self.rt.round_realized_pnl =
                                self.rt.round_realized_pnl.saturating_add(pnl);
                            self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                        }
                    }
                    let net_pnl = self.rt.round_realized_pnl - self.rt.round_fees;
                    self.settle_round(
                        symbol,
                        true,
                        MartingaleRoundOutcome::TrailingTakeProfit,
                        net_pnl,
                    )
                    .await;
                    return;
                }
            }
            self.persist_runtime_state_throttled().await;
            return;
        }

        // 3. Evaluate resting Paper LIMIT fills (Base limit / Safety / Fixed TP)
        if matches!(
            self.rt.phase,
            MartingalePhase::WaitingEntry | MartingalePhase::ActiveRound
        ) {
            let candidates = {
                let active = self.state.active_orders.read().await;
                PaperBroker::collect_limit_fill_candidates(&active, mark_price)
            };
            for filled in candidates {
                let was_active = matches!(
                    self.rt.phase,
                    MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit
                );
                self.on_paper_limit_filled(symbol, filled).await;
                if matches!(
                    self.rt.phase,
                    MartingalePhase::Idle | MartingalePhase::RoundSettling
                ) || *self.state.status.read().await != BotStatus::Running
                {
                    if was_active {
                        return;
                    }
                    break;
                }
            }
        }

        // 4. Open base round if Idle / WaitingEntry with satisfied condition
        if self.rt.phase == MartingalePhase::Idle && self.rt.active_base_client_order_id.is_none() {
            if self.entry_filters_allow_open(Some(mark_price)) {
                self.try_open_round().await;
            } else {
                self.rt.phase = MartingalePhase::WaitingEntry;
                self.persist_runtime_state().await;
            }
        } else if self.rt.phase == MartingalePhase::WaitingEntry
            && self.rt.active_base_client_order_id.is_none()
            && self.entry_filters_allow_open(Some(mark_price))
        {
            self.try_open_round().await;
        }
    }

    async fn step_live_on_mark_price(&mut self, symbol: &str, mark_price: Decimal) {
        if self.closing_in_flight {
            return;
        }
        if self.rt.phase == MartingalePhase::ActiveRound {
            if let (Some(_callback), Some(avg)) = (
                self.rt.active_round_config.trailing_tp_callback_pct,
                self.rt.avg_entry_price,
            ) {
                let rules = self.state.rules.read().await.clone();
                let tp_price =
                    ladder::compute_take_profit_price(avg, &self.rt.active_round_config, &rules);
                if ladder::take_profit_activated(
                    mark_price,
                    tp_price,
                    self.rt.active_round_config.direction,
                ) {
                    self.activate_trailing_take_profit(symbol, false, mark_price)
                        .await;
                }
            }
        }
        if self.rt.phase == MartingalePhase::TrailingTakeProfit {
            let prev_extreme = self.rt.trailing_extreme_price;
            self.update_trailing_peak(mark_price);
            if let (Some(extreme), Some(callback)) = (
                self.rt.trailing_extreme_price,
                self.rt.active_round_config.trailing_tp_callback_pct,
            ) {
                if ladder::trailing_callback_triggered(
                    mark_price,
                    extreme,
                    self.rt.active_round_config.direction,
                    callback,
                ) {
                    self.execute_live_trailing_close(symbol).await;
                    return;
                }
            }
            if self.rt.trailing_extreme_price != prev_extreme {
                self.persist_runtime_state_throttled().await;
            }
        } else if self.rt.phase == MartingalePhase::Idle
            && self.rt.active_base_client_order_id.is_none()
        {
            if self.entry_filters_allow_open(Some(mark_price)) {
                self.try_open_round().await;
            } else {
                self.rt.phase = MartingalePhase::WaitingEntry;
                self.persist_runtime_state().await;
            }
        } else if self.rt.phase == MartingalePhase::WaitingEntry
            && self.rt.active_base_client_order_id.is_none()
            && self.entry_filters_allow_open(Some(mark_price))
        {
            self.try_open_round().await;
        }
    }

    async fn persist_runtime_state_throttled(&mut self) {
        let now = std::time::Instant::now();
        if self
            .last_tick_persist_at
            .is_some_and(|prev| now.duration_since(prev) < Duration::from_secs(1))
        {
            return;
        }
        self.last_tick_persist_at = Some(now);
        self.persist_runtime_state().await;
    }

    fn update_trailing_peak(&mut self, mark_price: Decimal) {
        let next = match (
            self.rt.trailing_extreme_price,
            self.rt.active_round_config.direction,
        ) {
            (None, _) => mark_price,
            (Some(prev), GridDirection::Long) => prev.max(mark_price),
            (Some(prev), GridDirection::Short) => prev.min(mark_price),
        };
        self.rt.trailing_extreme_price = Some(next);
    }

    async fn activate_trailing_take_profit(
        &mut self,
        symbol: &str,
        is_paper: bool,
        mark_price: Decimal,
    ) {
        self.cancel_open_orders_matching(symbol, is_paper, false, |_| true)
            .await;
        self.rt.phase = MartingalePhase::TrailingTakeProfit;
        self.rt.trailing_extreme_price = Some(mark_price);
        self.state
            .add_log(
                "INFO",
                format!(
                    "轮次 #{} 已触发追踪止盈激活价，当前极值 {}，回撤 {}% 时市价平仓",
                    self.rt.round_id,
                    mark_price.normalize(),
                    self.rt
                        .active_round_config
                        .trailing_tp_callback_pct
                        .unwrap_or(Decimal::ZERO)
                        .normalize()
                ),
            )
            .await;
        self.persist_runtime_state().await;
    }

    fn estimate_round_net_pnl_before_close(
        &self,
        exit_price: Decimal,
        qty: Decimal,
        fee_rate: Decimal,
    ) -> Decimal {
        let avg = self.rt.avg_entry_price.unwrap_or(exit_price);
        let sign = ladder::direction_sign(self.rt.active_round_config.direction);
        let close_pnl = (exit_price - avg) * qty * sign;
        let close_fee = exit_price * qty * fee_rate;
        self.rt.round_realized_pnl + close_pnl - self.rt.round_fees - close_fee
    }

    async fn on_paper_limit_filled(&mut self, symbol: &str, filled: GridOrder) {
        let cid = filled.client_order_id.clone();
        if Some(cid.as_str()) == self.rt.active_base_client_order_id.as_deref() {
            self.rt.active_base_client_order_id = None;
            if let Some((pnl, fee)) = self
                .simulate_paper_fill_and_record(
                    symbol,
                    filled.side,
                    filled.price,
                    filled.quantity,
                    &cid,
                    false,
                    "首单",
                    None,
                )
                .await
            {
                self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                let rules = self.state.rules.read().await.clone();
                self.on_base_filled(symbol, &rules, filled.price, filled.quantity, true)
                    .await;
            }
            return;
        }
        if let Some((&idx, _)) = self
            .rt
            .active_safety_client_order_ids
            .iter()
            .find(|(_, id)| id.as_str() == cid)
        {
            self.rt.active_safety_client_order_ids.remove(&idx);
            let role = format!("安全单 #{idx}");
            if let Some((pnl, fee)) = self
                .simulate_paper_fill_and_record(
                    symbol,
                    filled.side,
                    filled.price,
                    filled.quantity,
                    &cid,
                    self.rt.active_round_config.post_only_safety,
                    &role,
                    None,
                )
                .await
            {
                self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                self.rt.filled_safety_indices.insert(idx);
                self.rt
                    .record_entry_fill(filled.price, filled.quantity, false);
                let rules = self.state.rules.read().await.clone();
                self.replenish_safety_and_tp(symbol, &rules, true).await;
            }
            return;
        }
        if Some(cid.as_str()) == self.rt.active_tp_client_order_id.as_deref() {
            self.rt.active_tp_client_order_id = None;
            let est = self.estimate_round_net_pnl_before_close(
                filled.price,
                filled.quantity,
                dec!(0.0002),
            );
            if let Some((pnl, fee)) = self
                .simulate_paper_fill_and_record(
                    symbol,
                    filled.side,
                    filled.price,
                    filled.quantity,
                    &cid,
                    true,
                    "固定止盈",
                    Some(est),
                )
                .await
            {
                self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
            }
            let net_pnl = self.rt.round_realized_pnl - self.rt.round_fees;
            self.settle_round(symbol, true, MartingaleRoundOutcome::TakeProfit, net_pnl)
                .await;
        }
    }

    async fn try_open_round(&mut self) {
        let cfg = self.state.config.read().await.clone();
        if *self.state.status.read().await != BotStatus::Running {
            return;
        }
        if RiskGuardEvaluator::global_position_limit_blocked(&self.state).await {
            return;
        }
        let symbol = cfg.exchange.symbol.clone();
        let is_paper = cfg.exchange.is_paper();
        let rules = self.state.rules.read().await.clone();
        let price = {
            let t = self.state.ticker.read().await;
            let mark = t.grid_reference_price();
            if mark <= Decimal::ZERO || !t.prices_are_fresh(Utc::now()) {
                return;
            }
            mark
        };
        let qty = if self.rt.active_round_config.base_order_type == MartingaleBaseOrderType::Market
        {
            calculate_market_quantity(&rules, price, self.rt.active_round_config.base_order_usdc)
        } else {
            rules.calculate_quantity(price, self.rt.active_round_config.base_order_usdc)
        };
        let Some(qty) = qty else {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log(
                    "ERROR",
                    "马丁首单数量不满足合约最小下单量或最小名义价值，已安全暂停",
                )
                .await;
            return;
        };
        let open_side = self.rt.active_round_config.direction.opening_side();
        let leg = self.rt.active_round_config.direction.leg_str().to_string();
        let cid = base_client_id();

        if is_paper {
            if self.rt.active_round_config.base_order_type == MartingaleBaseOrderType::Market {
                if let Some((pnl, fee)) = self
                    .simulate_paper_fill_and_record(
                        &symbol, open_side, price, qty, &cid, false, "首单", None,
                    )
                    .await
                {
                    self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                    self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                    self.on_base_filled(&symbol, &rules, price, qty, true).await;
                }
            } else {
                let mut ord = grid_direction_for_limit_order(
                    &symbol,
                    &cid,
                    open_side,
                    rules.round_price(price),
                    qty,
                    None,
                    OrderPurpose::Grid,
                    "首单".to_string(),
                );
                if PaperBroker::insert_order(&self.state, &mut ord).await {
                    self.rt.active_base_client_order_id = Some(cid);
                    self.rt.phase = MartingalePhase::WaitingEntry;
                    self.persist_runtime_state().await;
                }
            }
            return;
        }

        // Live entry
        if self.rt.active_round_config.base_order_type == MartingaleBaseOrderType::Market {
            let qty_str = rules.format_market_quantity(qty);
            match self
                .core
                .submit_market_order(
                    &self.client,
                    NewMarketOrderRequest {
                        symbol: &symbol,
                        side: open_side.as_str(),
                        position_side: &leg,
                        quantity: &qty_str,
                        client_order_id: &cid,
                        is_closing: false,
                    },
                )
                .await
            {
                Ok(resp) => {
                    let fill_price = execution_price(&resp, price);
                    let fill_qty = if resp.executed_qty > Decimal::ZERO {
                        resp.executed_qty
                    } else {
                        qty
                    };
                    self.record_live_trade_from_response(
                        &resp, fill_price, fill_qty, false, "首单", None,
                    )
                    .await;
                    self.on_base_filled(&symbol, &rules, fill_price, fill_qty, false)
                        .await;
                }
                Err(err) => {
                    error!(%symbol, %err, "马丁实盘市价首单提交失败");
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log("ERROR", format!("马丁首单开仓失败（已暂停）：{err}"))
                        .await;
                }
            }
        } else {
            let Some(guard) = self.state.try_exchange_submission() else {
                return;
            };
            let price_str = rules.format_price(price);
            let qty_str = rules.format_quantity(qty);
            let (res, fill_guard) = self
                .core
                .submit_limit_order(
                    &self.client,
                    guard,
                    NewOrderRequest {
                        symbol: &symbol,
                        side: open_side.as_str(),
                        position_side: &leg,
                        price: &price_str,
                        quantity: &qty_str,
                        client_order_id: &cid,
                        post_only: false,
                        is_closing: false,
                    },
                    |_| false,
                    |_| false,
                )
                .await;
            if let Some(mut fg) = fill_guard {
                let _ = self
                    .core
                    .sync_leg_position(&self.client, &symbol, cfg.leg_scope(), false)
                    .await;
                fg.resolve();
            }
            match res {
                Ok(resp) if resp.status == "FILLED" && resp.executed_qty > Decimal::ZERO => {
                    let fill_price = execution_price(&resp, price);
                    self.record_live_trade_from_response(
                        &resp,
                        fill_price,
                        resp.executed_qty,
                        false,
                        "首单",
                        None,
                    )
                    .await;
                    self.on_base_filled(&symbol, &rules, fill_price, resp.executed_qty, false)
                        .await;
                }
                Ok(resp) => {
                    let mut ord = grid_direction_for_limit_order(
                        &symbol,
                        &cid,
                        open_side,
                        resp.price,
                        resp.remaining_qty(),
                        Some(resp.order_id),
                        OrderPurpose::Grid,
                        "首单".to_string(),
                    );
                    ord.status = resp.open_order_status();
                    self.state
                        .active_orders
                        .write()
                        .await
                        .insert(cid.clone(), ord);
                    self.rt.active_base_client_order_id = Some(cid);
                    self.rt.phase = MartingalePhase::WaitingEntry;
                    self.persist_runtime_state().await;
                }
                Err(err) => {
                    warn!(%symbol, %err, "马丁限价首单挂单失败");
                    self.state
                        .add_log("WARN", format!("马丁限价首单挂单失败：{err}"))
                        .await;
                }
            }
        }
    }

    async fn on_base_filled(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        fill_price: Decimal,
        fill_qty: Decimal,
        is_paper: bool,
    ) {
        self.rt.round_id = self.rt.round_id.saturating_add(1);
        self.rt.phase = MartingalePhase::ActiveRound;
        self.rt.round_started_at = Some(Utc::now());
        self.rt.filled_safety_indices.clear();
        self.rt.active_safety_client_order_ids.clear();
        self.rt.base_entry_price = None;
        self.rt.avg_entry_price = None;
        self.rt.total_cost_notional = Decimal::ZERO;
        self.rt.position_qty = Decimal::ZERO;
        self.rt.trailing_extreme_price = None;
        self.rt.record_entry_fill(fill_price, fill_qty, true);

        self.state
            .add_log(
                "INFO",
                format!(
                    "马丁轮次 #{} 首单成交：{} @ {}（{}）",
                    self.rt.round_id,
                    fill_qty.normalize(),
                    fill_price.normalize(),
                    self.rt.active_round_config.direction.label_zh()
                ),
            )
            .await;

        if is_paper {
            self.refresh_paper_stop_order(symbol, rules);
        } else {
            let mark = self.resolve_mark_price(symbol).await.unwrap_or(fill_price);
            match self.sync_live_stop_loss(symbol, rules, mark).await {
                Ok(Some(fallback_order)) => {
                    self.handle_live_closing_order(
                        symbol,
                        fallback_order,
                        MartingaleRoundOutcome::StopLoss,
                        "硬止损",
                    )
                    .await;
                    return;
                }
                Ok(None) => {}
                Err(err) => {
                    error!(%err, "马丁首单后挂硬止损单失败，已安全暂停");
                    self.persist_runtime_state().await;
                    return;
                }
            }
        }
        self.replenish_safety_and_tp(symbol, rules, is_paper).await;
        self.state.check_global_position_limit().await;
    }

    async fn replenish_safety_and_tp(&mut self, symbol: &str, rules: &SymbolRules, is_paper: bool) {
        if self.rt.phase != MartingalePhase::ActiveRound {
            self.persist_runtime_state().await;
            return;
        }
        let Some(base_price) = self.rt.base_entry_price else {
            return;
        };

        // 1. Place missing safety orders inside active_safety_window (skipping already filled / active)
        let cfg = self.rt.active_round_config.clone();
        let mark_now = self.state.ticker.read().await.grid_reference_price();
        let pos = self.state.position.read().await.clone();
        let liq_close = RiskGuardEvaluator::liquidation_too_close(
            pos.size,
            mark_now,
            pos.liquidation_price,
            cfg.min_liquidation_distance_pct,
        );
        let max_cap_hit = cfg
            .max_position_usdc
            .is_some_and(|cap| pos.size.abs().saturating_mul(mark_now) >= cap);
        let global_blocked = RiskGuardEvaluator::global_position_limit_blocked(&self.state).await;

        if !liq_close && !max_cap_hit && !global_blocked {
            match ladder::build_safety_ladder(base_price, &cfg, rules) {
                Ok(ladder) => {
                    let pending_indices: Vec<usize> = ladder
                        .iter()
                        .filter(|p| !self.rt.filled_safety_indices.contains(&p.index))
                        .take(cfg.active_safety_window)
                        .map(|p| p.index)
                        .collect();
                    let open_side = cfg.direction.opening_side();
                    let leg = cfg.direction.leg_str().to_string();
                    let mut cumulative_projected_notional =
                        pos.size.abs().saturating_mul(mark_now.max(base_price));
                    for existing_idx in self.rt.active_safety_client_order_ids.keys() {
                        if let Some(p) = ladder.iter().find(|item| item.index == *existing_idx) {
                            cumulative_projected_notional =
                                cumulative_projected_notional.saturating_add(p.notional_usdc);
                        }
                    }

                    for idx in pending_indices {
                        if self.rt.active_safety_client_order_ids.contains_key(&idx) {
                            continue;
                        }
                        let Some(plan) = ladder.iter().find(|p| p.index == idx) else {
                            continue;
                        };
                        if let Some(cap) = cfg.max_position_usdc {
                            if cumulative_projected_notional + plan.notional_usdc > cap {
                                break;
                            }
                        }
                        let cid = safety_client_id(idx);
                        if is_paper {
                            let mut ord = grid_direction_for_limit_order(
                                symbol,
                                &cid,
                                open_side,
                                plan.price,
                                plan.quantity,
                                None,
                                OrderPurpose::Grid,
                                format!("安全单 #{idx}"),
                            );
                            if PaperBroker::insert_order(&self.state, &mut ord).await {
                                self.rt.active_safety_client_order_ids.insert(idx, cid);
                                cumulative_projected_notional = cumulative_projected_notional
                                    .saturating_add(plan.notional_usdc);
                            }
                        } else {
                            let Some(guard) = self.state.try_exchange_submission() else {
                                break;
                            };
                            let price_str = rules.format_price(plan.price);
                            let qty_str = rules.format_quantity(plan.quantity);
                            let (res, fill_guard) = self
                                .core
                                .submit_limit_order(
                                    &self.client,
                                    guard,
                                    NewOrderRequest {
                                        symbol,
                                        side: open_side.as_str(),
                                        position_side: &leg,
                                        price: &price_str,
                                        quantity: &qty_str,
                                        client_order_id: &cid,
                                        post_only: cfg.post_only_safety,
                                        is_closing: false,
                                    },
                                    |_| false,
                                    |_| false,
                                )
                                .await;
                            if let Some(mut fg) = fill_guard {
                                let _ = self
                                    .core
                                    .sync_leg_position(
                                        &self.client,
                                        symbol,
                                        cfg.direction.into(),
                                        false,
                                    )
                                    .await;
                                fg.resolve();
                            }
                            match res {
                                Ok(resp) => {
                                    let mut ord = grid_direction_for_limit_order(
                                        symbol,
                                        &cid,
                                        open_side,
                                        plan.price,
                                        plan.quantity,
                                        Some(resp.order_id),
                                        OrderPurpose::Grid,
                                        format!("安全单 #{idx}"),
                                    );
                                    ord.status = resp.open_order_status();
                                    let cid_copy = cid.clone();
                                    let _ = self
                                        .state
                                        .db
                                        .run_blocking({
                                            let ord = ord.clone();
                                            let sid = self.state.strategy_id().to_string();
                                            let leg = leg.clone();
                                            move |db| {
                                                db.save_managed_order_for_strategy(
                                                    &sid,
                                                    Some(&leg),
                                                    &ord,
                                                )
                                            }
                                        })
                                        .await;
                                    self.state
                                        .active_orders
                                        .write()
                                        .await
                                        .insert(cid_copy.clone(), ord);
                                    self.rt.active_safety_client_order_ids.insert(idx, cid_copy);
                                    cumulative_projected_notional = cumulative_projected_notional
                                        .saturating_add(plan.notional_usdc);
                                }
                                Err(err) => {
                                    warn!(idx, %err, "马丁安全单挂单失败");
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!(%err, "生成马丁安全单阶梯失败");
                }
            }
        }

        // 2. Place / replace fixed TP order unless trailing_tp_callback_pct handles exit directly.
        self.replace_take_profit_order(symbol, rules, is_paper)
            .await;
        self.persist_runtime_state().await;
    }

    async fn replace_take_profit_order(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        is_paper: bool,
    ) {
        if self.rt.phase != MartingalePhase::ActiveRound {
            return;
        }
        // Cancel existing fixed TP order first so updated avg entry & qty apply cleanly.
        self.cancel_open_orders_matching(symbol, is_paper, false, |cid| cid.starts_with("mtp_"))
            .await;

        // If trailing TP is enabled, exit executes via market order once callback fires; no fixed limit needed.
        if self
            .rt
            .active_round_config
            .trailing_tp_callback_pct
            .is_some()
        {
            return;
        }
        let Some(avg) = self.rt.avg_entry_price else {
            return;
        };
        let qty = rules.round_quantity(self.rt.position_qty);
        if qty < rules.min_qty {
            return;
        }
        let tp_price = ladder::compute_take_profit_price(avg, &self.rt.active_round_config, rules);
        if tp_price <= Decimal::ZERO {
            return;
        }
        let close_side = self.rt.active_round_config.direction.closing_side();
        let leg = self.rt.active_round_config.direction.leg_str().to_string();
        let cid = tp_client_id();

        if is_paper {
            let mut ord = grid_direction_for_limit_order(
                symbol,
                &cid,
                close_side,
                tp_price,
                qty,
                None,
                OrderPurpose::TakeProfit,
                "固定止盈".to_string(),
            );
            if PaperBroker::insert_order(&self.state, &mut ord).await {
                self.rt.active_tp_client_order_id = Some(cid);
            }
            return;
        }

        let Some(guard) = self.state.try_exchange_submission() else {
            return;
        };
        let price_str = rules.format_price(tp_price);
        let qty_str = rules.format_quantity(qty);
        let (res, fill_guard) = self
            .core
            .submit_limit_order(
                &self.client,
                guard,
                NewOrderRequest {
                    symbol,
                    side: close_side.as_str(),
                    position_side: &leg,
                    price: &price_str,
                    quantity: &qty_str,
                    client_order_id: &cid,
                    post_only: false,
                    is_closing: true,
                },
                |_| false,
                |_| false,
            )
            .await;
        if let Some(mut fg) = fill_guard {
            let _ = self
                .core
                .sync_leg_position(
                    &self.client,
                    symbol,
                    self.rt.active_round_config.direction.into(),
                    false,
                )
                .await;
            fg.resolve();
        }
        match res {
            Ok(resp) if resp.status == "FILLED" && resp.executed_qty > Decimal::ZERO => {
                self.handle_live_closing_order(
                    symbol,
                    resp,
                    MartingaleRoundOutcome::TakeProfit,
                    "固定止盈",
                )
                .await;
            }
            Ok(resp) => {
                let mut ord = grid_direction_for_limit_order(
                    symbol,
                    &cid,
                    close_side,
                    tp_price,
                    qty,
                    Some(resp.order_id),
                    OrderPurpose::TakeProfit,
                    "固定止盈".to_string(),
                );
                ord.status = resp.open_order_status();
                let _ = self
                    .state
                    .db
                    .run_blocking({
                        let ord = ord.clone();
                        let sid = self.state.strategy_id().to_string();
                        let leg = leg.clone();
                        move |db| db.save_managed_order_for_strategy(&sid, Some(&leg), &ord)
                    })
                    .await;
                self.state
                    .active_orders
                    .write()
                    .await
                    .insert(cid.clone(), ord);
                self.rt.active_tp_client_order_id = Some(cid);
            }
            Err(err) => {
                warn!(%symbol, %err, "马丁止盈限价单挂单失败");
                self.state
                    .add_log("WARN", format!("马丁止盈限价单挂单失败：{err}"))
                    .await;
            }
        }
    }

    async fn sync_cycle(&mut self) {
        let cfg = self.state.config.read().await.clone();
        if cfg.exchange.is_paper() || self.state.is_shutting_down() {
            return;
        }
        let symbol = cfg.exchange.symbol.clone();
        let leg = cfg.leg_scope();
        let Ok((rules, pos, _)) = self.sync_rules_and_leg_position(&symbol, leg, true).await else {
            return;
        };
        self.state
            .global_position_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.state.check_global_position_limit().await;
        self.pnl_reconciler
            .reconcile_unverified_trades(&self.state, &self.client)
            .await;
        let Ok(open_orders) = self.client.get_open_orders_for_periodic_sync(&symbol).await else {
            return;
        };
        let leg_open = ExecutionContext::filter_open_orders_for_leg(open_orders, leg);
        let open_algos_res = self.client.get_open_algo_orders(&symbol).await;
        let open_algos: Vec<_> = open_algos_res
            .as_ref()
            .map(|list| {
                list.iter()
                    .filter(|a| a.matches_leg(leg))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        // Check tracked base / safety / TP orders that disappeared from open_orders
        if let Some(base_cid) = self.rt.active_base_client_order_id.clone() {
            if !leg_open.iter().any(|o| o.client_order_id == base_cid) {
                if let Ok(Some(ord)) = self
                    .client
                    .lookup_order_by_client_id(&symbol, &base_cid)
                    .await
                {
                    if ord.is_terminal() && ord.executed_qty > Decimal::ZERO {
                        self.rt.active_base_client_order_id = None;
                        self.state.active_orders.write().await.remove(&base_cid);
                        let p = execution_price(&ord, pos.entry_price);
                        self.record_live_trade_from_response(
                            &ord,
                            p,
                            ord.executed_qty,
                            false,
                            "首单",
                            None,
                        )
                        .await;
                        self.on_base_filled(&symbol, &rules, p, ord.executed_qty, false)
                            .await;
                        return;
                    } else if ord.is_terminal() {
                        self.rt.active_base_client_order_id = None;
                        self.state.active_orders.write().await.remove(&base_cid);
                        self.rt.phase = MartingalePhase::Idle;
                        self.persist_runtime_state().await;
                    }
                }
            }
        }

        if let Some(tp_cid) = self.rt.active_tp_client_order_id.clone() {
            if !leg_open.iter().any(|o| o.client_order_id == tp_cid) {
                if let Ok(Some(ord)) = self
                    .client
                    .lookup_order_by_client_id(&symbol, &tp_cid)
                    .await
                {
                    if ord.is_terminal() && ord.executed_qty > Decimal::ZERO {
                        self.handle_live_closing_order(
                            &symbol,
                            ord,
                            MartingaleRoundOutcome::TakeProfit,
                            "固定止盈",
                        )
                        .await;
                        return;
                    } else if ord.is_terminal() {
                        // Fixed TP order was canceled or expired externally; clear and replenish.
                        self.rt.active_tp_client_order_id = None;
                        self.state.active_orders.write().await.remove(&tp_cid);
                        if self.rt.phase == MartingalePhase::ActiveRound
                            && !pos.size.is_zero()
                            && *self.state.status.read().await == BotStatus::Running
                        {
                            self.replace_take_profit_order(&symbol, &rules, false).await;
                            self.persist_runtime_state().await;
                        }
                    }
                }
            }
        }

        if matches!(
            self.rt.phase,
            MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit
        ) {
            if let Some(sl_cid) = self.rt.active_stop_client_algo_id.clone() {
                if open_algos_res.is_ok()
                    && !open_algos
                        .iter()
                        .any(|a| a.client_algo_id == sl_cid && a.is_open())
                {
                    if let Ok(Some(algo)) = self
                        .client
                        .get_algo_order(&symbol, self.rt.active_stop_algo_id, Some(&sl_cid))
                        .await
                    {
                        if algo.is_triggered() {
                            let _ = self
                                .cancel_open_orders_matching(&symbol, false, false, |_| true)
                                .await;
                            let _ = self.sync_rules_and_leg_position(&symbol, leg, false).await;
                            let exit_price = algo
                                .actual_price
                                .filter(|p| *p > Decimal::ZERO)
                                .or_else(|| {
                                    (pos.mark_price > Decimal::ZERO).then_some(pos.mark_price)
                                })
                                .or(self.rt.avg_entry_price)
                                .unwrap_or(Decimal::ONE);
                            let qty = self.rt.position_qty;
                            let est_pnl = if qty > Decimal::ZERO {
                                self.estimate_round_net_pnl_before_close(
                                    exit_price,
                                    qty,
                                    dec!(0.0005),
                                )
                            } else {
                                self.rt.round_realized_pnl - self.rt.round_fees
                            };
                            if qty > Decimal::ZERO {
                                let direction = self.rt.active_round_config.direction;
                                let close_side = direction.closing_side();
                                if let Some(oid) = algo
                                    .actual_order_id
                                    .as_deref()
                                    .and_then(|s| s.parse::<i64>().ok())
                                {
                                    self.pnl_reconciler.record_order_id(sl_cid.clone(), oid);
                                }
                                let trade = TradeRecord {
                                    strategy_id: Some(self.state.strategy_id().to_string()),
                                    strategy_type: Some(StrategyType::Martingale),
                                    position_side: Some(direction.leg_str().to_string()),
                                    trade_id: format!("live_algo_{}_{}", algo.algo_id, sl_cid),
                                    symbol: symbol.clone(),
                                    mode: TradingMode::Live,
                                    side: close_side,
                                    price: exit_price,
                                    quantity: qty,
                                    amount_usdc: exit_price.saturating_mul(qty),
                                    realized_pnl: Decimal::ZERO,
                                    commission: Decimal::ZERO,
                                    commission_asset: None,
                                    pnl_verified: false,
                                    is_maker: false,
                                    timestamp: Utc::now(),
                                    note: "硬止损".to_string(),
                                    client_order_id: sl_cid.clone(),
                                };
                                let _ = self
                                    .state
                                    .record_trade_with_paper_state(
                                        trade,
                                        Some(est_pnl),
                                        None,
                                        None,
                                        None,
                                    )
                                    .await;
                            }
                            self.settle_round(
                                &symbol,
                                false,
                                MartingaleRoundOutcome::StopLoss,
                                est_pnl,
                            )
                            .await;
                            return;
                        } else if !algo.is_open() && !pos.size.is_zero() {
                            // Hard SL was externally canceled/expired; re-place immediately.
                            self.rt.active_stop_algo_id = None;
                            self.rt.active_stop_client_algo_id = None;
                            let mark = self
                                .resolve_mark_price(&symbol)
                                .await
                                .unwrap_or(pos.mark_price);
                            if let Ok(Some(fallback_order)) = self
                                .ensure_live_algo_sl_present(&symbol, &rules, mark, &open_algos)
                                .await
                            {
                                self.handle_live_closing_order(
                                    &symbol,
                                    fallback_order,
                                    MartingaleRoundOutcome::StopLoss,
                                    "硬止损",
                                )
                                .await;
                                return;
                            }
                            self.persist_runtime_state().await;
                        }
                    }
                }
            }

            // Detect external liquidation or manual position closure while in an active round.
            if pos.size.is_zero() {
                let _ = self
                    .cancel_open_orders_matching(&symbol, false, true, |_| true)
                    .await;
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log(
                        "WARN",
                        format!("检测到 {symbol} 交易所持仓已归零（外部平仓或强平），已撤除残留挂单并暂停等待核对"),
                    )
                    .await;
                self.rt.reset_for_next_round();
                self.persist_runtime_state().await;
                return;
            }

            let filled_safeties: Vec<(usize, String)> = self
                .rt
                .active_safety_client_order_ids
                .iter()
                .filter(|(_, cid)| !leg_open.iter().any(|o| o.client_order_id == **cid))
                .map(|(idx, cid)| (*idx, cid.clone()))
                .collect();
            let mut safety_changed = false;
            for (idx, cid) in filled_safeties {
                if let Ok(Some(ord)) = self.client.lookup_order_by_client_id(&symbol, &cid).await {
                    if ord.is_terminal() && ord.executed_qty > Decimal::ZERO {
                        self.rt.active_safety_client_order_ids.remove(&idx);
                        self.state.active_orders.write().await.remove(&cid);
                        let p = execution_price(&ord, pos.entry_price);
                        self.rt.filled_safety_indices.insert(idx);
                        self.rt.record_entry_fill(p, ord.executed_qty, false);
                        let role = format!("安全单 #{idx}");
                        self.record_live_trade_from_response(
                            &ord,
                            p,
                            ord.executed_qty,
                            self.rt.active_round_config.post_only_safety,
                            &role,
                            None,
                        )
                        .await;
                        safety_changed = true;
                    } else if ord.is_terminal() {
                        self.rt.active_safety_client_order_ids.remove(&idx);
                        self.state.active_orders.write().await.remove(&cid);
                    }
                }
            }
            if safety_changed {
                self.replenish_safety_and_tp(&symbol, &rules, false).await;
            }
        }
    }

    async fn record_live_trade_from_response(
        &mut self,
        resp: &BinanceOrderResponse,
        price: Decimal,
        qty: Decimal,
        is_maker: bool,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) {
        let direction = self.rt.active_round_config.direction;
        if resp.order_id > 0 {
            self.pnl_reconciler
                .record_order_id(resp.client_order_id.clone(), resp.order_id);
        }
        if cycle_profit.is_none() {
            let est_fee_rate = if is_maker { dec!(0.0002) } else { dec!(0.0005) };
            let est_fee = price.saturating_mul(qty).saturating_mul(est_fee_rate);
            self.rt.round_fees = self.rt.round_fees.saturating_add(est_fee);
        }
        let trade = TradeRecord {
            strategy_id: Some(self.state.strategy_id().to_string()),
            strategy_type: Some(StrategyType::Martingale),
            position_side: Some(direction.leg_str().to_string()),
            trade_id: format!("live_{}_{}", resp.order_id, resp.client_order_id),
            symbol: resp.symbol.clone(),
            mode: TradingMode::Live,
            side: order_side_from_str(&resp.side),
            price,
            quantity: qty,
            amount_usdc: price.saturating_mul(qty),
            realized_pnl: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: None,
            pnl_verified: false,
            is_maker,
            timestamp: Utc::now(),
            note: role.to_string(),
            client_order_id: resp.client_order_id.clone(),
        };
        self.state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, None)
            .await;
    }

    async fn execute_live_trailing_close(&mut self, symbol: &str) {
        if self.closing_in_flight {
            return;
        }
        self.closing_in_flight = true;
        let res = self
            .close_live_leg_market(
                symbol,
                MartingaleRoundOutcome::TrailingTakeProfit,
                "追踪止盈",
            )
            .await;
        self.closing_in_flight = false;
        if let Err(err) = res {
            error!(%symbol, %err, "马丁追踪止盈市价平仓失败，已安全暂停");
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", format!("追踪止盈平仓失败（已暂停）：{err}"))
                .await;
        }
    }

    async fn close_live_leg_market(
        &mut self,
        symbol: &str,
        outcome: MartingaleRoundOutcome,
        role: &str,
    ) -> Result<()> {
        let rules = self.state.rules.read().await.clone();
        let direction = self.rt.active_round_config.direction;
        let close_side = direction.closing_side().as_str();
        let leg = direction.leg_str().to_string();
        let (_, pos, _) = self
            .sync_rules_and_leg_position(symbol, direction.into(), false)
            .await?;
        self.cancel_open_orders_matching(symbol, false, true, |_| true)
            .await;
        let close_qty = rules.round_market_quantity(pos.size.abs());
        if close_qty <= Decimal::ZERO {
            self.settle_round(symbol, false, outcome, Decimal::ZERO)
                .await;
            return Ok(());
        }
        let qty_str = rules.format_market_quantity(close_qty);
        let cid = close_client_id();
        let resp = self
            .core
            .submit_market_order(
                &self.client,
                NewMarketOrderRequest {
                    symbol,
                    side: close_side,
                    position_side: &leg,
                    quantity: &qty_str,
                    client_order_id: &cid,
                    is_closing: true,
                },
            )
            .await?;
        self.handle_live_closing_order(symbol, resp, outcome, role)
            .await;
        Ok(())
    }

    async fn handle_live_closing_order(
        &mut self,
        symbol: &str,
        resp: BinanceOrderResponse,
        outcome: MartingaleRoundOutcome,
        role: &str,
    ) {
        self.cancel_open_orders_matching(symbol, false, true, |_| true)
            .await;
        let fill_price = execution_price(&resp, self.rt.avg_entry_price.unwrap_or(Decimal::ONE));
        let fill_qty = if resp.executed_qty > Decimal::ZERO {
            resp.executed_qty
        } else {
            self.rt.position_qty
        };
        let est = self.estimate_round_net_pnl_before_close(
            fill_price,
            fill_qty,
            if role == "固定止盈" {
                dec!(0.0002)
            } else {
                dec!(0.0005)
            },
        );
        self.record_live_trade_from_response(
            &resp,
            fill_price,
            fill_qty,
            role == "固定止盈",
            role,
            Some(est),
        )
        .await;
        self.settle_round(symbol, false, outcome, est).await;
    }

    async fn settle_round(
        &mut self,
        symbol: &str,
        is_paper: bool,
        outcome: MartingaleRoundOutcome,
        net_pnl: Decimal,
    ) {
        let round_id = self.rt.round_id;
        let filled_safety_orders = self.rt.filled_safety_indices.len();
        let max_safety_orders = self.rt.active_round_config.max_safety_orders;
        let direction = self.rt.active_round_config.direction;
        let started_at = self.rt.round_started_at.unwrap_or_else(Utc::now);
        let duration_secs = (Utc::now() - started_at).num_seconds().max(0) as u64;
        let stop_on_sl = self.rt.active_round_config.stop_after_stop_loss;
        let auto_restart = self.rt.active_round_config.auto_restart;

        let should_pause = outcome == MartingaleRoundOutcome::ManualClose
            || !auto_restart
            || (outcome.is_stop_loss() && stop_on_sl);

        self.rt.phase = MartingalePhase::RoundSettling;
        let cfg_changed_for_kline = self.rt.reset_for_next_round();
        if outcome.is_stop_loss() && !should_pause {
            self.rt.cooldown_remaining_bars = self.rt.active_round_config.stop_loss_cooldown_bars;
        }
        if is_paper {
            self.paper_stop_order = None;
            self.state.active_orders.write().await.clear();
        }
        if cfg_changed_for_kline {
            self.setup_kline_subscription().await;
        }
        if should_pause {
            let _ = self.state.pause_trading().await;
        }
        self.state.check_global_position_limit().await;
        self.state
            .add_log(
                if outcome.is_stop_loss() { "WARN" } else { "INFO" },
                format!(
                    "马丁轮次 #{round_id} {}：安全单 {filled_safety_orders}/{max_safety_orders}，净盈亏 {}",
                    outcome.label_zh(),
                    net_pnl.normalize()
                ),
            )
            .await;

        let (strategy_id, strategy_name, mode) = {
            let cfg = self.state.config.read().await;
            (
                cfg.resolved_strategy_id(),
                cfg.strategy_name.clone(),
                cfg.exchange.trading_mode(),
            )
        };
        self.state
            .notify_martingale_round(MartingaleRoundNotification {
                strategy_id,
                symbol: symbol.to_string(),
                strategy_name,
                mode,
                direction,
                round_id,
                outcome,
                filled_safety_orders,
                max_safety_orders,
                net_pnl,
                duration_secs,
                auto_restart: !should_pause,
                timestamp: Utc::now(),
            })
            .await;
        self.persist_runtime_state().await;
    }

    pub(crate) async fn handle_control_action(&mut self, action: BotControlAction) {
        if self.state.is_shutting_down() && !matches!(action, BotControlAction::Shutdown { .. }) {
            if let BotControlAction::UpdateConfig { reply, .. }
            | BotControlAction::UpdateGlobalConfig { reply, .. }
            | BotControlAction::Resume { reply, .. }
            | BotControlAction::Rebalance { reply, .. }
            | BotControlAction::Reverse { reply, .. }
            | BotControlAction::CloseRound { reply, .. } = action
            {
                let _ = reply.send(Err("程序正在退出，操作未执行".into()));
            }
            return;
        }
        match action {
            BotControlAction::Shutdown { removing, reply } => {
                self.state.request_shutdown();
                let paused = self.state.pause_for_shutdown().await;
                let (symbol, is_paper) = {
                    let cfg = self.state.config.read().await;
                    (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
                };
                let cancel_ok = self
                    .cancel_open_orders_matching(&symbol, is_paper, removing, |cid| {
                        removing || !cid.starts_with("msl_")
                    })
                    .await;
                self.persist_runtime_state().await;
                if cancel_ok && paused.is_ok() {
                    let _ = self.state.commit_shutdown_recovery().await;
                }
                let _ = reply.send(paused.map_err(|e| e.to_string()));
            }
            BotControlAction::Pause
            | BotControlAction::PauseAlreadyPersisted
            | BotControlAction::CancelAll
            | BotControlAction::CancelAllAlreadyPersisted
            | BotControlAction::GlobalRiskCancel => {
                let is_global_risk = matches!(action, BotControlAction::GlobalRiskCancel);
                let (symbol, is_paper) = {
                    let cfg = self.state.config.read().await;
                    (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
                };
                if matches!(
                    action,
                    BotControlAction::Pause | BotControlAction::CancelAll
                ) {
                    let _ = self.state.pause_trading().await;
                }
                let cancel_tp = matches!(
                    action,
                    BotControlAction::CancelAll | BotControlAction::CancelAllAlreadyPersisted
                );
                let cancel_ok = self
                    .cancel_open_orders_matching(&symbol, is_paper, false, |cid| {
                        is_safety_client_id(cid)
                            || cid.starts_with("mb_")
                            || (cancel_tp && cid.starts_with("mtp_"))
                    })
                    .await;
                if is_global_risk {
                    if cancel_ok {
                        self.state
                            .global_cancel_pending
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                    } else {
                        self.state
                            .add_log("ERROR", "马丁全局风控撤单未完成，将继续重试")
                            .await;
                    }
                    self.state
                        .global_cancel_queued
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                }
                self.persist_runtime_state().await;
            }
            BotControlAction::Resume {
                expected_mode,
                expected_epoch,
                reply,
            } => {
                let res = self
                    .state
                    .resume_trading_in_mode(expected_mode, expected_epoch)
                    .await
                    .map_err(|e| e.to_string());
                if res.is_ok() {
                    let (symbol, is_paper, rules) = {
                        let cfg = self.state.config.read().await;
                        (
                            cfg.exchange.symbol.clone(),
                            cfg.exchange.is_paper(),
                            self.state.rules.read().await.clone(),
                        )
                    };
                    if self.rt.phase == MartingalePhase::ActiveRound {
                        self.replenish_safety_and_tp(&symbol, &rules, is_paper)
                            .await;
                    }
                }
                let _ = reply.send(res);
            }
            BotControlAction::CloseRound {
                expected_mode,
                reply,
            } => {
                let res = self.handle_close_round(expected_mode).await;
                let _ = reply.send(res);
            }
            BotControlAction::Rebalance { reply, .. } => {
                let _ = reply.send(Err("马丁格尔策略不支持重建网格操作".into()));
            }
            BotControlAction::Reverse { reply, .. } => {
                let _ = reply.send(Err("马丁格尔策略不支持一键反手操作".into()));
            }
            BotControlAction::UpdateConfig { config, reply } => {
                let res = self.apply_config_update(*config).await;
                let _ = reply.send(res);
            }
            BotControlAction::UpdateGlobalConfig { config, reply } => {
                let mut updated = self.state.config.read().await.clone();
                config.apply_to(&mut updated);
                let res = self.apply_config_update(updated).await;
                let _ = reply.send(res);
            }
        }
    }

    async fn handle_close_round(
        &mut self,
        expected_mode: TradingMode,
    ) -> std::result::Result<(), String> {
        let (mode, symbol, is_paper) = {
            let cfg = self.state.config.read().await;
            (
                cfg.exchange.trading_mode(),
                cfg.exchange.symbol.clone(),
                cfg.exchange.is_paper(),
            )
        };
        if expected_mode == TradingMode::Unknown || expected_mode != mode {
            return Err("策略运行模式已改变，无法结清当前轮次".into());
        }
        if matches!(
            self.rt.phase,
            MartingalePhase::Idle | MartingalePhase::WaitingEntry
        ) && self.rt.position_qty.is_zero()
        {
            let _ = self
                .cancel_open_orders_matching(&symbol, is_paper, true, |_| true)
                .await;
            let _ = self.state.pause_trading().await;
            self.rt.reset_for_next_round();
            self.persist_runtime_state().await;
            return Ok(());
        }

        if is_paper {
            let qty = self.state.position.read().await.size.abs();
            let mark = {
                let t = self.state.ticker.read().await;
                t.grid_reference_price()
            };
            let close_price = if mark > Decimal::ZERO {
                mark
            } else {
                self.rt.avg_entry_price.unwrap_or(Decimal::ONE)
            };
            let close_side = self.rt.active_round_config.direction.closing_side();
            let cid = close_client_id();
            self.cancel_open_orders_matching(&symbol, true, true, |_| true)
                .await;
            if qty > Decimal::ZERO {
                let est = self.estimate_round_net_pnl_before_close(close_price, qty, dec!(0.0005));
                if let Some((pnl, fee)) = self
                    .simulate_paper_fill_and_record(
                        &symbol,
                        close_side,
                        close_price,
                        qty,
                        &cid,
                        false,
                        "手动结清",
                        Some(est),
                    )
                    .await
                {
                    self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                    self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
                }
            }
            let net_pnl = self.rt.round_realized_pnl - self.rt.round_fees;
            self.settle_round(&symbol, true, MartingaleRoundOutcome::ManualClose, net_pnl)
                .await;
            Ok(())
        } else {
            self.close_live_leg_market(&symbol, MartingaleRoundOutcome::ManualClose, "手动结清")
                .await
                .map_err(|e| format!("手动结清本轮失败：{e}"))
        }
    }

    async fn apply_config_update(&mut self, config: AppConfig) -> std::result::Result<(), String> {
        config.validate().map_err(|e| e.to_string())?;
        let m_cfg = config
            .martingale_config()
            .cloned()
            .ok_or_else(|| "缺少马丁格尔配置".to_string())?;
        let prev_cfg = self.state.config.read().await.clone();
        let mode_changed = prev_cfg.exchange.is_paper() != config.exchange.is_paper();
        let symbol_changed = prev_cfg.exchange.symbol != config.exchange.symbol;
        let credentials_changed = prev_cfg.exchange.api_key != config.exchange.api_key
            || prev_cfg.exchange.api_secret != config.exchange.api_secret
            || prev_cfg.exchange.recv_window != config.exchange.recv_window;
        if (mode_changed || symbol_changed) && self.rt.position_qty > Decimal::ZERO {
            return Err(
                "马丁策略持仓轮次进行中，禁止切换交易对或模拟/实盘模式，请先结清本轮".into(),
            );
        }
        let symbol = config.exchange.symbol.clone();
        let is_paper = config.exchange.is_paper();
        let next_sync = config.exchange.sync_interval_secs.max(1);
        if next_sync != self.sync_interval_secs {
            self.sync_interval_secs = next_sync;
            self.sync_interval_changed = true;
        }
        if mode_changed || symbol_changed || credentials_changed {
            self.client = Arc::new(self.client.reconfig(&config.exchange));
            self.pnl_reconciler.reset();
            self.core.reset_hedge_alert();
            if symbol_changed || mode_changed {
                self.rules_loaded_symbol = None;
            }
            if let Some(tx) = &self.market_stream_tx {
                let _ = tx.send(symbol.clone());
            }
            if let Some(tx) = &self.user_scope_tx {
                let _ = tx.send(UserDataScope {
                    client: Arc::clone(&self.client),
                    symbol: symbol.clone(),
                    leg_scope: config.leg_scope(),
                    is_paper,
                });
            }
            if mode_changed {
                let _ = self
                    .cancel_open_orders_matching(
                        &prev_cfg.exchange.symbol,
                        prev_cfg.exchange.is_paper(),
                        true,
                        |_| true,
                    )
                    .await;
                self.rt.reset_for_next_round();
                self.paper_stop_order = None;
                let _ = self.state.pause_trading().await;
            }
        }

        let rules = self.state.rules.read().await.clone();
        let outcome = self.rt.apply_hot_config(m_cfg);
        self.state
            .save_runtime_config(config)
            .await
            .map_err(|e| e.to_string())?;
        if mode_changed {
            self.state.refresh_current_scope().await;
        }

        if outcome.resync_kline
            && matches!(
                self.rt.phase,
                MartingalePhase::Idle | MartingalePhase::WaitingEntry
            )
        {
            self.setup_kline_subscription().await;
        }
        if outcome.refresh_tp {
            self.replace_take_profit_order(&symbol, &rules, is_paper)
                .await;
        }
        if outcome.refresh_sl {
            if is_paper {
                self.refresh_paper_stop_order(&symbol, &rules);
            } else {
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .unwrap_or_else(|| self.rt.base_entry_price.unwrap_or(Decimal::ONE));
                if let Ok(Some(fallback_order)) =
                    self.sync_live_stop_loss(&symbol, &rules, mark).await
                {
                    self.handle_live_closing_order(
                        &symbol,
                        fallback_order,
                        MartingaleRoundOutcome::StopLoss,
                        "硬止损",
                    )
                    .await;
                }
            }
        }
        if outcome.next_round_queued {
            self.state
                .add_log(
                    "INFO",
                    "持仓轮次中修改了首单/安全单/趋势过滤参数，已排队至下一轮自动生效；止盈/止损已即时更新",
                )
                .await;
        }
        self.persist_runtime_state().await;
        Ok(())
    }
}
