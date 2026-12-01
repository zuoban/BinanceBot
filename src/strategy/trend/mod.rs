mod execution_ops;
mod orders;
pub(crate) mod signals;
pub(crate) mod state;
mod sync;

#[cfg(test)]
mod tests;

use crate::config::TrendConfig;
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::BinanceFuturesClient;
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::exchange::ws::{KlineStreamHub, KlineSubscription, UserDataScope};
use crate::server::state::AppState;
use crate::strategy::core::{
    recv_kline_bar, recv_user_data_wakeup, ExecutionContext, HedgeModeCheckResult, PaperBroker,
    PaperStopOrder, PnlReconciler,
};
use crate::strategy::precision::SymbolRules;
use crate::telegram::TrendEventKind;
use crate::types::{
    is_timestamp_fresh, BotControlAction, BotStatus, GridDirection, KlineBar, TickerInfo,
    TrendPositionState, MARKET_PRICE_MAX_AGE_SECS,
};
use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use signals::*;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::interval;
use tracing::{error, warn};

pub(super) const SAFETY_SYNC_GRACE_EPSILON_FACTOR: Decimal = dec!(0.001);

pub struct TrendTradingEngine {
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
    evaluator: TrendSignalEvaluator,
    rt: state::TrendPersistedState,
    paper_stop_order: Option<PaperStopOrder>,
    pnl_reconciler: PnlReconciler,
    rules_loaded_symbol: Option<String>,
    last_tick_persist_at: Option<std::time::Instant>,
    sync_interval_secs: u64,
    sync_interval_changed: bool,
    closing_in_flight: bool,
}

impl TrendTradingEngine {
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
            .and_then(|c| c.trend_config().cloned())
            .unwrap_or_default();
        let sync_interval_secs = state
            .config
            .try_read()
            .map_or(3, |c| c.exchange.sync_interval_secs.max(1));
        let evaluator = TrendSignalEvaluator::new(initial_cfg.clone()).unwrap_or_else(|_| {
            TrendSignalEvaluator::new(TrendConfig::default())
                .expect("default TrendConfig must always construct a valid TrendSignalEvaluator")
        });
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
            evaluator,
            rt: state::TrendPersistedState::new(initial_cfg),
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

    pub(super) async fn setup_kline_subscription(&mut self) {
        self.kline_sub = None;
        let t_cfg = self.rt.active_config.clone();
        if let Ok(ev) = TrendSignalEvaluator::new(t_cfg.clone()) {
            self.evaluator = ev;
        }
        let symbol = self.state.config.read().await.exchange.symbol.clone();
        let adx_warmup = t_cfg
            .adx_filter
            .as_ref()
            .map(|f| f.period.saturating_mul(2))
            .unwrap_or(0);
        let warmup_count = match &t_cfg.template {
            crate::config::TrendTemplateConfig::Donchian {
                entry_period,
                filter_ema_period,
                ..
            } => (*entry_period)
                .max(filter_ema_period.unwrap_or(0))
                .max(t_cfg.atr_period)
                .max(adx_warmup)
                .saturating_add(20),
            crate::config::TrendTemplateConfig::DualEma { slow_period, .. } => (*slow_period)
                .max(t_cfg.atr_period)
                .max(adx_warmup)
                .saturating_add(20),
            crate::config::TrendTemplateConfig::Supertrend { atr_period, .. } => (*atr_period)
                .max(t_cfg.atr_period)
                .max(adx_warmup)
                .saturating_add(20),
        };
        if let Some(hub) = &self.kline_hub {
            match hub
                .subscribe(
                    &symbol,
                    &t_cfg.kline_interval,
                    Some(Arc::clone(&self.client)),
                    warmup_count,
                )
                .await
            {
                Ok(sub) => {
                    for bar in sub.cached_bars.iter().filter(|b| b.is_closed) {
                        let mut dummy_cd = self.rt.cooldown_remaining;
                        let _ = self.evaluator.push_bar_and_evaluate(
                            bar,
                            self.rt.position_state,
                            &mut dummy_cd,
                        );
                        if self
                            .rt
                            .last_processed_kline_close_ms
                            .is_none_or(|prev| bar.close_time_ms > prev)
                        {
                            self.rt.last_processed_kline_close_ms = Some(bar.close_time_ms);
                        }
                    }
                    self.rt.indicators = self.evaluator.snapshot.clone();
                    self.kline_sub = Some(sub);
                }
                Err(err) => {
                    warn!(%symbol, interval = %t_cfg.kline_interval, %err, "CTA 趋势 K线订阅预热失败");
                }
            }
        }
    }

    pub(crate) async fn initialize(&mut self) -> Result<()> {
        let cfg = self.state.config.read().await.clone();
        let t_cfg = cfg.trend_config().cloned().unwrap_or_default();
        self.load_runtime_state_from_db(&t_cfg).await?;
        let symbol = cfg.exchange.symbol.clone();

        if cfg.exchange.is_paper() {
            if let Ok(info) = self.client.get_exchange_info(Some(&symbol)).await {
                if let Some(rules) = SymbolRules::from_exchange_info(&info, &symbol) {
                    *self.state.rules.write().await = rules;
                }
            }
            self.refresh_paper_stop_order(&symbol);
            self.setup_kline_subscription().await;
            self.persist_runtime_state().await;
            return Ok(());
        }

        match self.core.verify_hedge_mode(&self.client, true, true).await {
            HedgeModeCheckResult::Verified => {}
            HedgeModeCheckResult::NotHedgeMode => {
                anyhow::bail!("账户未开启双向持仓模式，实盘 CTA 趋势策略已暂停");
            }
            HedgeModeCheckResult::Unavailable(detail) => {
                anyhow::bail!("无法确认账户双向持仓模式：{detail}");
            }
        }

        if let Err(err) = self.client.sync_server_time().await {
            warn!(%symbol, %err, "CTA 启动同步币安服务器时间失败，继续初始化");
        }
        let (rules, pos, _) = self
            .sync_rules_and_position(&symbol, cfg.leg_scope(), false)
            .await?;
        let open_algos: Vec<_> = self
            .client
            .get_open_algo_orders(&symbol)
            .await?
            .into_iter()
            .filter(|a| a.matches_leg(cfg.leg_scope()))
            .collect();

        let pos_qty = pos.size.abs();
        if self.rt.position_state == TrendPositionState::Flat {
            if pos_qty > Decimal::ZERO {
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log(
                        "ERROR",
                        format!(
                            "启动核对发现 {symbol} {} 腿存在未记录 CTA 持仓 ({})，但本地为空仓状态，已安全暂停等待核对",
                            cfg.leg_scope().as_str(),
                            pos_qty.normalize()
                        ),
                    )
                    .await;
                anyhow::bail!("CTA 持仓与本地空仓状态冲突");
            }
        } else if pos_qty.is_zero() {
            let mut triggered_algo = None;
            if let Some(algo_id) = self.rt.active_stop_algo_id {
                if let Ok(Some(algo)) = self
                    .client
                    .get_algo_order(&symbol, Some(algo_id), None)
                    .await
                {
                    if algo.is_triggered() {
                        triggered_algo = Some(algo);
                    }
                }
            }
            if let Some(algo) = triggered_algo {
                let dir = match self.rt.position_state {
                    TrendPositionState::Short => GridDirection::Short,
                    TrendPositionState::Long | TrendPositionState::Flat => GridDirection::Long,
                };
                let exec_px = algo
                    .actual_price
                    .filter(|p| *p > Decimal::ZERO)
                    .or_else(|| (pos.mark_price > Decimal::ZERO).then_some(pos.mark_price))
                    .or(self.rt.entry_price)
                    .unwrap_or(Decimal::ONE);
                let qty = self.rt.position_qty;
                let entry_px = self.rt.entry_price.unwrap_or(exec_px);
                let est_exit_fee = exec_px.saturating_mul(qty).saturating_mul(dec!(0.0005));
                let net = match self.rt.position_state {
                    TrendPositionState::Long => (exec_px - entry_px).saturating_mul(qty),
                    TrendPositionState::Short => (entry_px - exec_px).saturating_mul(qty),
                    TrendPositionState::Flat => Decimal::ZERO,
                } - self.rt.entry_fees
                    - est_exit_fee;
                self.record_live_algo_stop_trade(
                    &symbol,
                    dir,
                    &algo,
                    exec_px,
                    qty,
                    "离线硬止损",
                    Some(net),
                )
                .await;
                self.finalize_close(
                    &symbol,
                    dir,
                    TrendEventKind::StopLoss,
                    exec_px,
                    qty,
                    net,
                    "启动核对确认 CTA 条件止损单已于离线期间触发平仓",
                )
                .await;
            } else {
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log(
                        "WARN",
                        format!("启动核对发现 {symbol} 交易所已空仓但未确认止损触发，已重置本地持仓并安全暂停等待核对"),
                    )
                    .await;
                self.rt
                    .clear_position(Some("离线期间外部平仓（已暂停）".into()));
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
                            "启动核对发现 {symbol} CTA 持仓数量偏差过大（交易所={}, 本地={}），已安全暂停",
                            pos_qty.normalize(),
                            self.rt.position_qty.normalize()
                        ),
                    )
                    .await;
                anyhow::bail!("CTA 持仓数量偏差超出容差");
            }
            let algo_exists = self
                .rt
                .active_stop_algo_id
                .is_some_and(|id| open_algos.iter().any(|a| a.algo_id == id));
            if !algo_exists {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .unwrap_or(pos.mark_price);
                if let Some(fallback_resp) = self.sync_live_stop_loss(&symbol, &rules, mark).await?
                {
                    self.handle_live_closing_response(
                        &symbol,
                        fallback_resp,
                        TrendEventKind::StopLoss,
                        "重启补挂止损立即触发兜底市价平仓",
                    )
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
            let _ = self.resolve_mark_price(&symbol).await;
            self.persist_runtime_state().await;
        }
    }

    pub(crate) async fn run(mut self) {
        let mut ticker = interval(Duration::from_secs(self.sync_interval_secs.max(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if self.sync_interval_changed {
                self.sync_interval_changed = false;
                ticker = interval(Duration::from_secs(self.sync_interval_secs.max(1)));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            }
            tokio::select! {
                biased;
                action = self.action_rx.recv() => {
                    let Some(action) = action else { break; };
                    let shutting_down = matches!(action, BotControlAction::Shutdown { .. });
                    self.handle_control_action(action).await;
                    if shutting_down {
                        break;
                    }
                }
                bar = recv_kline_bar(&mut self.kline_sub) => {
                    if let Some(bar) = bar {
                        self.handle_kline_bar(bar).await;
                    }
                }
                ok = recv_user_data_wakeup(&mut self.user_data_rx) => {
                    if ok {
                        self.sync_cycle().await;
                    }
                }
                res = self.ticker_rx.recv() => {
                    match res {
                        Ok(t) => self.handle_ticker_update(t).await,
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = ticker.tick() => {
                    self.sync_cycle().await;
                }
            }
        }
    }

    pub(super) async fn resolve_mark_price(&self, symbol: &str) -> Option<Decimal> {
        let t = self.state.ticker.read().await;
        if t.symbol == symbol && t.mark_price > Decimal::ZERO {
            Some(t.mark_price)
        } else if t.symbol == symbol && t.last_price > Decimal::ZERO {
            Some(t.last_price)
        } else {
            None
        }
    }

    pub(crate) async fn handle_kline_bar(&mut self, bar: KlineBar) {
        if !bar.is_closed {
            return;
        }
        if self
            .rt
            .last_processed_kline_close_ms
            .is_some_and(|last| bar.close_time_ms <= last)
        {
            return;
        }

        self.rt.last_processed_kline_close_ms = Some(bar.close_time_ms);
        let mut cooldown = self.rt.cooldown_remaining;
        let action =
            self.evaluator
                .push_bar_and_evaluate(&bar, self.rt.position_state, &mut cooldown);
        self.rt.cooldown_remaining = cooldown;
        self.rt.indicators = self.evaluator.snapshot.clone();

        if *self.state.status.read().await != BotStatus::Running {
            self.rt.ignore_signals_until_close_ms = Some(bar.close_time_ms);
            self.persist_runtime_state().await;
            return;
        }

        if let Some(cutoff) = self.rt.ignore_signals_until_close_ms {
            if bar.close_time_ms <= cutoff {
                self.rt.ignore_signals_until_close_ms = None;
                self.state
                    .add_log(
                        "INFO",
                        "CTA 已忽略暂停期间收盘的历史K线信号，等待下一根完整K线再评估入场",
                    )
                    .await;
                self.persist_runtime_state().await;
                return;
            }
            self.rt.ignore_signals_until_close_ms = None;
        }

        self.execute_signal_action(action, bar.close).await;
        self.persist_runtime_state().await;
    }

    pub(crate) async fn handle_ticker_update(&mut self, ticker_update: TickerInfo) {
        let (symbol, is_paper) = {
            let cfg = self.state.config.read().await;
            (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
        };
        if ticker_update.symbol != symbol {
            return;
        }
        let now = Utc::now();
        {
            let mut cur_ticker = self.state.ticker.write().await;
            if ticker_update.last_price > Decimal::ZERO
                && is_timestamp_fresh(ticker_update.update_time, now, MARKET_PRICE_MAX_AGE_SECS)
            {
                cur_ticker.last_price = ticker_update.last_price;
                cur_ticker.update_time = ticker_update.update_time;
            }
            if ticker_update.mark_price > Decimal::ZERO
                && is_timestamp_fresh(
                    ticker_update.mark_update_time,
                    now,
                    MARKET_PRICE_MAX_AGE_SECS,
                )
            {
                cur_ticker.mark_price = ticker_update.mark_price;
                cur_ticker.mark_update_time = ticker_update.mark_update_time;
            }
            cur_ticker.symbol = ticker_update.symbol.clone();
        }

        if is_paper {
            PaperBroker::update_valuation(&self.state).await;
        }
        if *self.state.status.read().await != BotStatus::Running {
            return;
        }
        let mark_price = {
            let t = self.state.ticker.read().await;
            if t.mark_price_is_fresh(now) {
                t.mark_price
            } else if t.last_price > Decimal::ZERO && t.prices_are_fresh(now) {
                t.last_price
            } else {
                return;
            }
        };
        self.step_on_mark_price(&symbol, mark_price, is_paper).await;
    }

    pub(crate) async fn step_on_mark_price(
        &mut self,
        symbol: &str,
        mark_price: Decimal,
        is_paper: bool,
    ) {
        if self.rt.position_state == TrendPositionState::Flat {
            return;
        }
        let rules = self.state.rules.read().await.clone();

        // 1. Paper hard STOP_MARKET check
        if is_paper {
            if let Some(stop) = self.paper_stop_order.as_ref() {
                if stop.is_triggered(mark_price) {
                    self.close_position(
                        symbol.to_string(),
                        rules,
                        true,
                        mark_price,
                        TrendEventKind::StopLoss,
                        "ATR 硬止损触发平仓",
                    )
                    .await;
                    self.persist_runtime_state().await;
                    return;
                }
            }
        }

        // 2. Update trailing extreme price
        let prev_extreme = self.rt.trailing_extreme_price;
        let prev_trailing = self.rt.trailing_stop_price;
        let prev_stop = self.rt.stop_loss_price;
        let next_extreme = match (self.rt.position_state, self.rt.trailing_extreme_price) {
            (TrendPositionState::Long, Some(prev)) => Some(prev.max(mark_price)),
            (TrendPositionState::Long, None) => Some(mark_price),
            (TrendPositionState::Short, Some(prev)) => Some(prev.min(mark_price)),
            (TrendPositionState::Short, None) => Some(mark_price),
            (TrendPositionState::Flat, _) => None,
        };
        self.rt.trailing_extreme_price = next_extreme;

        // 3. Evaluate dynamic trailing stop / callback breach
        if let (Some(entry), Some(extreme)) = (self.rt.entry_price, self.rt.trailing_extreme_price)
        {
            if let Some(candidate_tr) = compute_trailing_stop_price(
                self.rt.position_state,
                entry,
                extreme,
                self.rt.entry_atr.or(self.rt.indicators.atr),
                &self.rt.active_config,
                &rules,
            ) {
                let updated_tr = match (self.rt.position_state, self.rt.trailing_stop_price) {
                    (TrendPositionState::Long, Some(prev)) => prev.max(candidate_tr),
                    (TrendPositionState::Short, Some(prev)) => prev.min(candidate_tr),
                    (_, _) => candidate_tr,
                };
                self.rt.trailing_stop_price = Some(updated_tr);

                if trailing_stop_breached(self.rt.position_state, mark_price, updated_tr) {
                    self.close_position(
                        symbol.to_string(),
                        rules,
                        is_paper,
                        mark_price,
                        TrendEventKind::TrailingExit,
                        "移动止盈防线击穿平仓",
                    )
                    .await;
                    self.persist_runtime_state().await;
                    return;
                }

                // Sync tightened trailing stop to hard STOP_MARKET when debounce threshold is exceeded
                let effective_candidate = self.rt.effective_stop_price().unwrap_or(updated_tr);
                if should_move_stop_loss(
                    self.rt.position_state,
                    self.rt.stop_loss_price,
                    effective_candidate,
                    self.rt.entry_atr.or(self.rt.indicators.atr),
                    self.rt.active_config.sl_update_debounce_pct,
                ) {
                    self.rt.stop_loss_price = Some(effective_candidate);
                    if is_paper {
                        self.refresh_paper_stop_order(symbol);
                    } else {
                        match self.sync_live_stop_loss(symbol, &rules, mark_price).await {
                            Ok(Some(fallback_resp)) => {
                                self.handle_live_closing_response(
                                    symbol,
                                    fallback_resp,
                                    TrendEventKind::TrailingExit,
                                    "更新移动止损单立即触发市价平仓",
                                )
                                .await;
                                return;
                            }
                            Ok(None) => {}
                            Err(err) => {
                                error!(%symbol, %err, "CTA 更新移动止损单失败");
                                self.state
                                    .add_log("ERROR", format!("CTA 更新移动止损单失败：{err}"))
                                    .await;
                                self.persist_runtime_state().await;
                                return;
                            }
                        }
                    }
                }
            }
        }
        if self.rt.stop_loss_price != prev_stop {
            self.last_tick_persist_at = Some(std::time::Instant::now());
            self.persist_runtime_state().await;
        } else if self.rt.trailing_extreme_price != prev_extreme
            || self.rt.trailing_stop_price != prev_trailing
        {
            let now = std::time::Instant::now();
            if self
                .last_tick_persist_at
                .is_none_or(|prev| now.duration_since(prev) >= Duration::from_secs(1))
            {
                self.last_tick_persist_at = Some(now);
                self.persist_runtime_state().await;
            }
        }
    }
}
