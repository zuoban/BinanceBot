pub(crate) mod ladder;
mod orders;
mod paper;
mod round;
pub(crate) mod state;
mod sync;

#[cfg(test)]
mod tests;

use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::BinanceFuturesClient;
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::exchange::ws::{KlineStreamHub, KlineSubscription, UserDataScope};
use crate::server::state::AppState;
use crate::strategy::core::{
    recv_kline_bar, recv_user_data_wakeup, ExecutionContext, HedgeModeCheckResult, PaperBroker,
    PaperStopOrder, PnlReconciler, RiskGuardEvaluator,
};
use crate::strategy::indicators::{Ema, Rsi};
use crate::strategy::precision::SymbolRules;
use crate::telegram::MartingaleRoundOutcome;
use crate::types::{
    is_timestamp_fresh, BotControlAction, BotStatus, GridDirection, KlineBar, MartingalePhase,
    TickerInfo, MARKET_PRICE_MAX_AGE_SECS,
};
use anyhow::Result;
use chrono::Utc;
use orders::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::interval;
use tracing::{info, warn};

pub(super) const SAFETY_SYNC_GRACE_EPSILON_FACTOR: Decimal = dec!(0.0001);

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
    runtime_load_failed: bool,
    last_tick_persist_at: Option<std::time::Instant>,
    sync_interval_secs: u64,
    sync_interval_changed: bool,
    closing_in_flight: bool,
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
            runtime_load_failed: false,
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

    pub(super) async fn setup_kline_subscription(&mut self) {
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

        let mut rules = rules;
        let mut pos = pos;
        let mut open_algos = open_algos;
        let mut pos_qty = pos.size.abs();
        self.adopt_open_live_orders(&open_orders).await;
        if self.rt.pending_close.is_some() {
            if let Err(err) = self.reconcile_pending_close(&symbol).await {
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log("WARN", format!("启动时马丁平仓单待核对：{err}"))
                    .await;
            }
            if self.rt.pending_close.is_some() {
                self.state
                    .global_position_ready
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                self.state.check_global_position_limit().await;
                self.setup_kline_subscription().await;
                return self.save_runtime_state().await;
            }
            let (fresh_rules, fresh_pos, _) = self
                .sync_rules_and_leg_position(&symbol, cfg.leg_scope(), false)
                .await?;
            let fresh_open_orders = ExecutionContext::filter_open_orders_for_leg(
                self.client.get_open_orders(&symbol).await?,
                cfg.leg_scope(),
            );
            open_algos = self
                .client
                .get_open_algo_orders(&symbol)
                .await?
                .into_iter()
                .filter(|a| a.matches_leg(cfg.leg_scope()))
                .collect();
            rules = fresh_rules;
            pos = fresh_pos;
            pos_qty = pos.size.abs();
            self.adopt_open_live_orders(&fresh_open_orders).await;
        }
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
                        .check_and_handle_offline_exit(&symbol, &open_algos)
                        .await?;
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

    pub(super) async fn resolve_mark_price(&self, symbol: &str) -> Option<Decimal> {
        let mark = self.state.ticker.read().await.mark_price;
        if mark > Decimal::ZERO {
            return Some(mark);
        }
        self.client.get_mark_price(symbol).await.ok()
    }

    pub(super) async fn handle_kline_bar(&mut self, bar: KlineBar) {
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

    pub(super) async fn handle_trend_kline_bar(&mut self, bar: KlineBar) {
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

    pub(super) fn entry_filters_allow_open(&self, mark_price: Option<Decimal>) -> bool {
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

    pub(super) async fn handle_ticker_update(&mut self, ticker_update: TickerInfo) {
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

    pub(super) async fn enforce_opening_risk_guards(
        &mut self,
        mark_price: Decimal,
        is_paper: bool,
    ) {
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

    pub(super) async fn step_live_on_mark_price(&mut self, symbol: &str, mark_price: Decimal) {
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

    pub(super) async fn persist_runtime_state_throttled(&mut self) {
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

    pub(super) fn update_trailing_peak(&mut self, mark_price: Decimal) {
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

    pub(super) fn estimate_round_net_pnl_before_close(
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
}
