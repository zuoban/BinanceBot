mod orders;
pub(crate) mod signals;
pub(crate) mod state;

#[cfg(test)]
mod tests;

use crate::config::{AppConfig, StrategyType, TrendConfig};
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::{BinanceFuturesClient, NewMarketOrderRequest};
use crate::exchange::market_cache::MarketCache;
use crate::exchange::position_cache::PositionCache;
use crate::exchange::ws::{KlineStreamHub, KlineSubscription, UserDataScope};
use crate::exchange::BinanceOrderResponse;
use crate::server::state::AppState;
use crate::strategy::core::{
    ExecutionContext, HedgeModeCheckResult, PaperBroker, PaperStopOrder, PnlReconciler,
    RiskGuardEvaluator,
};
use crate::strategy::precision::SymbolRules;
use crate::telegram::{TrendEventKind, TrendTradeNotification};
use crate::types::{
    is_timestamp_fresh, BotControlAction, BotStatus, GridDirection, KlineBar, TickerInfo,
    TradeRecord, TradingMode, TrendPositionState, MARKET_PRICE_MAX_AGE_SECS,
};
use anyhow::Result;
use chrono::Utc;
use orders::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use signals::*;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::interval;
use tracing::{error, warn};

const SAFETY_SYNC_GRACE_EPSILON_FACTOR: Decimal = dec!(0.001);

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

    async fn setup_kline_subscription(&mut self) {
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

    async fn resolve_mark_price(&self, symbol: &str) -> Option<Decimal> {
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

    async fn execute_signal_action(&mut self, action: TrendSignalAction, signal_price: Decimal) {
        let cfg = self.state.config.read().await.clone();
        let symbol = cfg.exchange.symbol.clone();
        let is_paper = cfg.exchange.is_paper();
        let rules = self.state.rules.read().await.clone();

        match action {
            TrendSignalAction::Hold => {}
            TrendSignalAction::Enter { direction, reason } => {
                if self.rt.position_state != TrendPositionState::Flat {
                    return;
                }
                self.open_position(symbol, rules, is_paper, direction, signal_price, reason)
                    .await;
            }
            TrendSignalAction::Exit { reason } => {
                if self.rt.position_state == TrendPositionState::Flat {
                    return;
                }
                self.close_position(
                    symbol,
                    rules,
                    is_paper,
                    signal_price,
                    TrendEventKind::SignalExit,
                    &reason,
                )
                .await;
            }
            TrendSignalAction::ReverseFlip { to, reason } => {
                if self.rt.position_state == TrendPositionState::Flat {
                    self.open_position(symbol, rules, is_paper, to, signal_price, reason)
                        .await;
                    return;
                }
                let closed_ok = self
                    .close_position(
                        symbol.clone(),
                        rules.clone(),
                        is_paper,
                        signal_price,
                        TrendEventKind::ReverseFlip,
                        &format!("双向反手先平旧腿：{reason}"),
                    )
                    .await;
                if !closed_ok {
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log(
                            "ERROR",
                            "CTA 双向反手平仓失败或无法确认归零，已安全暂停且禁止开出反向腿",
                        )
                        .await;
                    return;
                }
                if *self.state.status.read().await != BotStatus::Running {
                    return;
                }
                self.open_position(symbol, rules, is_paper, to, signal_price, reason)
                    .await;
            }
        }
    }

    async fn open_position(
        &mut self,
        symbol: String,
        rules: SymbolRules,
        is_paper: bool,
        direction: GridDirection,
        ref_price: Decimal,
        reason: String,
    ) {
        if RiskGuardEvaluator::global_position_limit_blocked(&self.state).await {
            self.state
                .add_log("WARN", "全局风险上限已触发：跳过本次 CTA 信号开仓")
                .await;
            return;
        }
        let pos = self.state.position.read().await.clone();
        if RiskGuardEvaluator::liquidation_too_close(
            pos.size,
            ref_price,
            pos.liquidation_price,
            self.rt.active_config.min_liquidation_distance_pct,
        ) {
            self.state
                .add_log("WARN", "强平距离保护触发：跳过本次 CTA 信号开仓")
                .await;
            return;
        }
        let Some(qty) = compute_entry_quantity(
            ref_price,
            self.rt.indicators.sizing_atr,
            &self.rt.active_config,
            &rules,
        ) else {
            self.state
                .add_log("WARN", "CTA 计算目标开仓数量低于合约最小下单门槛，跳过开仓")
                .await;
            return;
        };
        let target_state = match direction {
            GridDirection::Long => TrendPositionState::Long,
            GridDirection::Short => TrendPositionState::Short,
        };
        let side = opening_side_for_dir(direction);
        let leg = leg_str_for_state(target_state);
        let cid = entry_client_id();

        let (exec_price, exec_qty, entry_fee) = if is_paper {
            let Some((_, fee)) = self
                .simulate_paper_market_fill_and_record(
                    &symbol, side, leg, ref_price, qty, &cid, &reason, None,
                )
                .await
            else {
                return;
            };
            (ref_price, qty, fee)
        } else {
            let qty_str = rules.format_market_quantity(qty);
            match self
                .core
                .submit_market_order(
                    &self.client,
                    NewMarketOrderRequest {
                        symbol: &symbol,
                        side: side.as_str(),
                        position_side: leg,
                        quantity: &qty_str,
                        client_order_id: &cid,
                        is_closing: false,
                    },
                )
                .await
            {
                Ok(resp) if resp.executed_qty > Decimal::ZERO => {
                    let px = execution_price(&resp, ref_price);
                    let fee = px
                        .saturating_mul(resp.executed_qty)
                        .saturating_mul(dec!(0.0005));
                    self.record_live_trade_from_response(
                        &symbol, direction, side, &resp, px, &reason, None,
                    )
                    .await;
                    (px, resp.executed_qty, fee)
                }
                Ok(_) => {
                    self.state.add_log("WARN", "CTA 市价开仓返回零成交").await;
                    return;
                }
                Err(err) => {
                    error!(%symbol, %err, "CTA 实盘市价开仓失败");
                    self.state
                        .add_log("ERROR", format!("CTA 实盘市价开仓失败：{err}"))
                        .await;
                    return;
                }
            }
        };

        let sl = compute_initial_stop_price(
            target_state,
            exec_price,
            self.rt.indicators.atr,
            self.rt.indicators.supertrend,
            &self.rt.active_config,
            &rules,
        );
        self.rt.entry_fees = entry_fee;
        self.rt.record_open(
            target_state,
            exec_price,
            exec_qty,
            self.rt.indicators.atr,
            sl,
            reason.clone(),
        );
        self.state
            .add_log(
                "INFO",
                format!(
                    "CTA {}开仓成交：{} @ {}（数量 {}，初始止损 {}）",
                    direction.label_zh(),
                    symbol,
                    exec_price.normalize(),
                    exec_qty.normalize(),
                    sl.map_or_else(|| "--".to_string(), |p| p.normalize().to_string())
                ),
            )
            .await;

        if is_paper {
            self.refresh_paper_stop_order(&symbol);
        } else {
            match self.sync_live_stop_loss(&symbol, &rules, exec_price).await {
                Ok(Some(fallback_resp)) => {
                    self.handle_live_closing_response(
                        &symbol,
                        fallback_resp,
                        TrendEventKind::StopLoss,
                        "开仓后挂止损立即触发兜底市价平仓",
                    )
                    .await;
                    return;
                }
                Ok(None) => {}
                Err(err) => {
                    error!(%symbol, %err, "CTA 开仓后挂止损单失败");
                    self.state
                        .add_log("ERROR", format!("CTA 开仓后挂止损单失败：{err}"))
                        .await;
                    self.state.check_global_position_limit().await;
                    return;
                }
            }
        }

        let (strategy_id, strategy_name, mode) = {
            let cfg = self.state.config.read().await;
            (
                cfg.resolved_strategy_id(),
                cfg.strategy_name.clone(),
                cfg.exchange.trading_mode(),
            )
        };
        self.state
            .notify_trend_event(TrendTradeNotification {
                strategy_id,
                symbol,
                strategy_name,
                mode,
                template_label: self.rt.active_config.template.label_zh(),
                signal_direction: direction,
                kind: TrendEventKind::Entry,
                execution_price: exec_price,
                quantity: exec_qty,
                stop_loss_price: sl,
                net_pnl: None,
                reason,
                timestamp: Utc::now(),
            })
            .await;
        self.state.check_global_position_limit().await;
    }

    async fn close_position(
        &mut self,
        symbol: String,
        rules: SymbolRules,
        is_paper: bool,
        mark_price: Decimal,
        kind: TrendEventKind,
        reason: &str,
    ) -> bool {
        if self.rt.position_state == TrendPositionState::Flat {
            return true;
        }
        if self.closing_in_flight {
            return false;
        }
        self.closing_in_flight = true;

        let prev_side = self.rt.position_state;
        let close_dir = match prev_side {
            TrendPositionState::Short => GridDirection::Short,
            TrendPositionState::Long | TrendPositionState::Flat => GridDirection::Long,
        };
        let close_side = closing_side_for_state(prev_side);
        let leg = leg_str_for_state(prev_side);

        let result = if is_paper {
            self.paper_stop_order = None;
            let qty = self.state.position.read().await.size.abs();
            if qty > Decimal::ZERO {
                let entry_px = self.rt.entry_price.unwrap_or(mark_price);
                let raw_pnl = match prev_side {
                    TrendPositionState::Long => (mark_price - entry_px).saturating_mul(qty),
                    TrendPositionState::Short => (entry_px - mark_price).saturating_mul(qty),
                    TrendPositionState::Flat => Decimal::ZERO,
                };
                let est_exit_fee = mark_price.saturating_mul(qty).saturating_mul(dec!(0.0005));
                let est_net = raw_pnl - self.rt.entry_fees - est_exit_fee;
                let cid = exit_client_id();
                if let Some((realized, fee)) = self
                    .simulate_paper_market_fill_and_record(
                        &symbol,
                        close_side,
                        leg,
                        mark_price,
                        qty,
                        &cid,
                        reason,
                        Some(est_net),
                    )
                    .await
                {
                    let net_pnl = realized - self.rt.entry_fees - fee;
                    self.finalize_close(&symbol, close_dir, kind, mark_price, qty, net_pnl, reason)
                        .await;
                }
            } else {
                self.rt.clear_position(Some(reason.to_string()));
            }
            true
        } else {
            // Keep hard STOP_MARKET alive until after the closing market order succeeds
            // (eliminates any naked window if position sync or market close fails).
            let cfg_scope = {
                let cfg = self.state.config.read().await;
                cfg.leg_scope()
            };
            let synced_qty = match self
                .core
                .sync_leg_position(&self.client, &symbol, cfg_scope, false)
                .await
            {
                Ok((p, _)) => p.size.abs(),
                Err(err) => {
                    warn_slippage_if_none(&symbol, &anyhow::anyhow!("平仓前同步持仓失败: {err:?}"));
                    self.closing_in_flight = false;
                    return false;
                }
            };
            if synced_qty.is_zero() {
                self.cancel_live_stop_loss(&symbol).await;
                self.rt.clear_position(Some(reason.to_string()));
                self.closing_in_flight = false;
                return true;
            }
            let qty_str = rules.format_market_quantity(synced_qty);
            let cid = exit_client_id();
            match self
                .core
                .submit_market_order(
                    &self.client,
                    NewMarketOrderRequest {
                        symbol: &symbol,
                        side: close_side.as_str(),
                        position_side: leg,
                        quantity: &qty_str,
                        client_order_id: &cid,
                        is_closing: true,
                    },
                )
                .await
            {
                Ok(resp) => {
                    let exec_px = execution_price(&resp, mark_price);
                    let exec_qty = if resp.executed_qty > Decimal::ZERO {
                        resp.executed_qty
                    } else {
                        synced_qty
                    };
                    let entry_px = self.rt.entry_price.unwrap_or(exec_px);
                    let raw_pnl = match prev_side {
                        TrendPositionState::Long => (exec_px - entry_px).saturating_mul(exec_qty),
                        TrendPositionState::Short => (entry_px - exec_px).saturating_mul(exec_qty),
                        TrendPositionState::Flat => Decimal::ZERO,
                    };
                    let fee = exec_px
                        .saturating_mul(exec_qty)
                        .saturating_mul(dec!(0.0005));
                    let net_pnl = raw_pnl - self.rt.entry_fees - fee;
                    self.record_live_trade_from_response(
                        &symbol,
                        close_dir,
                        close_side,
                        &resp,
                        exec_px,
                        reason,
                        Some(net_pnl),
                    )
                    .await;
                    // Verify old leg is actually flat BEFORE clearing local state or opening ReverseFlip.
                    let after_pos = self
                        .core
                        .sync_leg_position(
                            &self.client,
                            &symbol,
                            crate::config::PositionLegScope::from(close_dir),
                            false,
                        )
                        .await;
                    match after_pos {
                        Ok((pos, _)) if pos.size.is_zero() => {
                            self.cancel_live_stop_loss(&symbol).await;
                            self.finalize_close(
                                &symbol, close_dir, kind, exec_px, exec_qty, net_pnl, reason,
                            )
                            .await;
                            true
                        }
                        Ok((pos, _)) => {
                            self.rt.position_qty = pos.size.abs();
                            self.state
                                .add_log(
                                    "WARN",
                                    format!(
                                        "CTA 平仓后仍有残留持仓 ({})，保留止损保护并取消反手",
                                        pos.size.abs().normalize()
                                    ),
                                )
                                .await;
                            self.persist_runtime_state().await;
                            false
                        }
                        Err(err) => {
                            warn!(%symbol, ?err, "CTA 平仓后核对持仓失败，保留止损保护并取消反手");
                            self.state
                                .add_log("WARN", "CTA 平仓后无法确认持仓归零，已取消后续反手")
                                .await;
                            self.persist_runtime_state().await;
                            false
                        }
                    }
                }
                Err(err) => {
                    error!(%symbol, %err, "CTA 实盘市价平仓失败");
                    self.state
                        .add_log("ERROR", format!("CTA 实盘市价平仓失败：{err}"))
                        .await;
                    false
                }
            }
        };

        self.closing_in_flight = false;
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_close(
        &mut self,
        symbol: &str,
        direction: GridDirection,
        kind: TrendEventKind,
        exec_price: Decimal,
        exec_qty: Decimal,
        net_pnl: Decimal,
        reason: &str,
    ) {
        self.rt.clear_position(Some(reason.to_string()));
        if kind.is_stop_loss() || kind == TrendEventKind::ManualClose {
            if let crate::config::TrendTemplateConfig::DualEma { cooldown_bars, .. } =
                &self.rt.active_config.template
            {
                self.rt.cooldown_remaining = *cooldown_bars;
            }
        }
        self.state
            .add_log(
                if kind.is_stop_loss() { "WARN" } else { "INFO" },
                format!(
                    "CTA {}：{} @ {}（数量 {}，净盈亏 {}）",
                    kind.label_zh(),
                    symbol,
                    exec_price.normalize(),
                    exec_qty.normalize(),
                    net_pnl.round_dp(4).normalize()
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
            .notify_trend_event(TrendTradeNotification {
                strategy_id,
                symbol: symbol.to_string(),
                strategy_name,
                mode,
                template_label: self.rt.active_config.template.label_zh(),
                signal_direction: direction,
                kind,
                execution_price: exec_price,
                quantity: exec_qty,
                stop_loss_price: None,
                net_pnl: Some(net_pnl),
                reason: reason.to_string(),
                timestamp: Utc::now(),
            })
            .await;
        self.state.check_global_position_limit().await;
    }

    async fn handle_live_closing_response(
        &mut self,
        symbol: &str,
        resp: BinanceOrderResponse,
        kind: TrendEventKind,
        reason: &str,
    ) {
        let dir = match self.rt.position_state {
            TrendPositionState::Short => GridDirection::Short,
            TrendPositionState::Long | TrendPositionState::Flat => GridDirection::Long,
        };
        let side = closing_side_for_state(self.rt.position_state);
        let exec_px = execution_price(&resp, self.rt.entry_price.unwrap_or(Decimal::ZERO));
        let qty = if resp.executed_qty > Decimal::ZERO {
            resp.executed_qty
        } else {
            self.rt.position_qty
        };
        let entry_px = self.rt.entry_price.unwrap_or(exec_px);
        let raw_pnl = match self.rt.position_state {
            TrendPositionState::Long => (exec_px - entry_px).saturating_mul(qty),
            TrendPositionState::Short => (entry_px - exec_px).saturating_mul(qty),
            TrendPositionState::Flat => Decimal::ZERO,
        };
        let fee = exec_px.saturating_mul(qty).saturating_mul(dec!(0.0005));
        let net_pnl = raw_pnl - self.rt.entry_fees - fee;
        self.record_live_trade_from_response(
            symbol,
            dir,
            side,
            &resp,
            exec_px,
            reason,
            Some(net_pnl),
        )
        .await;
        self.finalize_close(symbol, dir, kind, exec_px, qty, net_pnl, reason)
            .await;
        self.persist_runtime_state().await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_live_trade_from_response(
        &mut self,
        symbol: &str,
        direction: GridDirection,
        side: crate::types::OrderSide,
        resp: &BinanceOrderResponse,
        price: Decimal,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) {
        let qty = resp.executed_qty;
        if qty <= Decimal::ZERO {
            return;
        }
        if resp.order_id > 0 {
            self.pnl_reconciler
                .record_order_id(resp.client_order_id.clone(), resp.order_id);
        }
        let notional = price.saturating_mul(qty);
        let trade = TradeRecord {
            strategy_id: Some(self.state.strategy_id().to_string()),
            strategy_type: Some(StrategyType::Trend),
            position_side: Some(direction.leg_str().to_string()),
            trade_id: format!("live_{}_{}", resp.order_id, resp.client_order_id),
            symbol: symbol.to_string(),
            mode: TradingMode::Live,
            side,
            price,
            quantity: qty,
            amount_usdc: notional,
            realized_pnl: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: None,
            pnl_verified: false,
            is_maker: false,
            timestamp: Utc::now(),
            note: role.to_string(),
            client_order_id: resp.client_order_id.clone(),
        };
        let _ = self
            .state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, None)
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_live_algo_stop_trade(
        &mut self,
        symbol: &str,
        direction: GridDirection,
        algo: &crate::exchange::BinanceAlgoOrderResponse,
        price: Decimal,
        qty: Decimal,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) {
        if qty <= Decimal::ZERO {
            return;
        }
        let cid = if !algo.client_algo_id.is_empty() {
            algo.client_algo_id.clone()
        } else {
            format!("tsl_algo_{}", algo.algo_id)
        };
        if let Some(oid) = algo
            .actual_order_id
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
        {
            self.pnl_reconciler.record_order_id(cid.clone(), oid);
        }
        let close_side = direction.closing_side();
        let trade = TradeRecord {
            strategy_id: Some(self.state.strategy_id().to_string()),
            strategy_type: Some(StrategyType::Trend),
            position_side: Some(direction.leg_str().to_string()),
            trade_id: format!("live_algo_{}_{}", algo.algo_id, cid),
            symbol: symbol.to_string(),
            mode: TradingMode::Live,
            side: close_side,
            price,
            quantity: qty,
            amount_usdc: price.saturating_mul(qty),
            realized_pnl: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: None,
            pnl_verified: false,
            is_maker: false,
            timestamp: Utc::now(),
            note: role.to_string(),
            client_order_id: cid,
        };
        let _ = self
            .state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, None)
            .await;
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

    async fn sync_cycle(&mut self) {
        let cfg = self.state.config.read().await.clone();
        if cfg.exchange.is_paper() || self.state.is_shutting_down() {
            return;
        }
        let symbol = cfg.exchange.symbol.clone();
        let leg = cfg.leg_scope();
        let Ok((rules, pos, _acc)) = self.sync_rules_and_position(&symbol, leg, true).await else {
            return;
        };
        self.state
            .global_position_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.state.check_global_position_limit().await;
        self.pnl_reconciler
            .reconcile_unverified_trades(&self.state, &self.client)
            .await;
        if self.rt.position_state != TrendPositionState::Flat && pos.size.is_zero() {
            if let Some(algo_id) = self.rt.active_stop_algo_id {
                if let Ok(Some(algo)) = self
                    .client
                    .get_algo_order(&symbol, Some(algo_id), None)
                    .await
                {
                    if algo.is_triggered() {
                        let dir = match self.rt.position_state {
                            TrendPositionState::Short => GridDirection::Short,
                            TrendPositionState::Long | TrendPositionState::Flat => {
                                GridDirection::Long
                            }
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
                            "硬止损",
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
                            "交易所 STOP_MARKET 硬止损已触发",
                        )
                        .await;
                        self.persist_runtime_state().await;
                        return;
                    }
                }
            }
            self.rt.clear_position(Some("外部已平仓，本地重置".into()));
            self.persist_runtime_state().await;
        } else if self.rt.position_state != TrendPositionState::Flat
            && !pos.size.is_zero()
            && self.rt.effective_stop_price().is_some()
            && *self.state.status.read().await == BotStatus::Running
        {
            let open_algos = self
                .client
                .get_open_algo_orders(&symbol)
                .await
                .ok()
                .map(|list| {
                    list.into_iter()
                        .filter(|a| a.matches_leg(leg) && a.is_open())
                        .collect::<Vec<_>>()
                });
            let missing_stop = match (&open_algos, self.rt.active_stop_algo_id) {
                (Some(list), Some(id)) => !list.iter().any(|a| a.algo_id == id),
                (Some(_), None) | (None, None) => true,
                (None, Some(_)) => false,
            };
            if missing_stop {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .unwrap_or(pos.mark_price);
                match self.sync_live_stop_loss(&symbol, &rules, mark).await {
                    Ok(Some(fallback_resp)) => {
                        self.handle_live_closing_response(
                            &symbol,
                            fallback_resp,
                            TrendEventKind::StopLoss,
                            "周期对账补挂止损立即触发兜底市价平仓",
                        )
                        .await;
                    }
                    Ok(None) => self.persist_runtime_state().await,
                    Err(err) => {
                        error!(%symbol, %err, "CTA 周期对账补挂止损失败");
                        self.state
                            .add_log("ERROR", format!("CTA 周期对账补挂止损失败：{err}"))
                            .await;
                        self.persist_runtime_state().await;
                    }
                }
            }
        }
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
                let _ = reply.send(Err("引擎正在关闭".into()));
            }
            return;
        }
        match action {
            BotControlAction::Pause
            | BotControlAction::PauseAlreadyPersisted
            | BotControlAction::CancelAll
            | BotControlAction::CancelAllAlreadyPersisted
            | BotControlAction::GlobalRiskCancel => {
                let is_global_risk = matches!(action, BotControlAction::GlobalRiskCancel);
                let mut cancel_ok = true;
                if matches!(
                    action,
                    BotControlAction::Pause | BotControlAction::CancelAll
                ) {
                    let _ = self.state.pause_trading().await;
                }
                if matches!(
                    action,
                    BotControlAction::CancelAll
                        | BotControlAction::CancelAllAlreadyPersisted
                        | BotControlAction::GlobalRiskCancel
                ) {
                    let (symbol, is_paper, leg) = {
                        let cfg = self.state.config.read().await;
                        (
                            cfg.exchange.symbol.clone(),
                            cfg.exchange.is_paper(),
                            cfg.leg_scope(),
                        )
                    };
                    if is_paper {
                        self.state.active_orders.write().await.clear();
                    } else if let Ok(open_orders) =
                        self.client.get_open_orders_for_periodic_sync(&symbol).await
                    {
                        let leg_open =
                            ExecutionContext::filter_open_orders_for_leg(open_orders, leg);
                        let mut canceled_count = 0usize;
                        for ord in leg_open {
                            if self
                                .client
                                .cancel_order(&symbol, Some(ord.order_id), None)
                                .await
                                .is_ok()
                            {
                                canceled_count += 1;
                                let cid = ord.client_order_id.clone();
                                let _ = self
                                    .state
                                    .db
                                    .run_blocking(move |db| db.delete_managed_order(&cid))
                                    .await;
                                self.state
                                    .active_orders
                                    .write()
                                    .await
                                    .remove(&ord.client_order_id);
                            } else {
                                cancel_ok = false;
                            }
                        }
                        if canceled_count > 0 {
                            self.state
                                .add_log(
                                    "INFO",
                                    format!(
                                        "CTA 已撤销本腿 {canceled_count} 笔普通挂单（保护性 STOP_MARKET 止损单保留）"
                                    ),
                                )
                                .await;
                        }
                    } else {
                        cancel_ok = false;
                    }
                }
                if is_global_risk {
                    if cancel_ok {
                        self.state
                            .global_cancel_pending
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                    } else {
                        self.state
                            .add_log("ERROR", "CTA 全局风控撤单未完成，将继续重试")
                            .await;
                    }
                    self.state
                        .global_cancel_queued
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                }
                self.rt.ignore_signals_until_close_ms = Some(
                    Utc::now()
                        .timestamp_millis()
                        .max(self.rt.last_processed_kline_close_ms.unwrap_or(0)),
                );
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
                    if self.rt.position_state == TrendPositionState::Flat {
                        self.rt.ignore_signals_until_close_ms = Some(
                            Utc::now()
                                .timestamp_millis()
                                .max(self.rt.last_processed_kline_close_ms.unwrap_or(0)),
                        );
                    }
                    self.setup_kline_subscription().await;
                    self.persist_runtime_state().await;
                }
                let _ = reply.send(res);
            }
            BotControlAction::CloseRound {
                expected_mode,
                reply,
            } => {
                let (mode, symbol, is_paper) = {
                    let cfg = self.state.config.read().await;
                    (
                        cfg.exchange.trading_mode(),
                        cfg.exchange.symbol.clone(),
                        cfg.exchange.is_paper(),
                    )
                };
                if expected_mode == TradingMode::Unknown || expected_mode != mode {
                    let _ = reply.send(Err("策略运行模式已改变，无法平仓".into()));
                    return;
                }
                let rules = self.state.rules.read().await.clone();
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .or(self.rt.entry_price)
                    .unwrap_or(Decimal::ONE);
                let ok = self
                    .close_position(
                        symbol,
                        rules,
                        is_paper,
                        mark,
                        TrendEventKind::ManualClose,
                        "手动市价平仓",
                    )
                    .await;
                let _ = self.state.pause_trading().await;
                self.persist_runtime_state().await;
                let _ = reply.send(if ok {
                    Ok(())
                } else {
                    Err("手动市价平仓失败，请查看运行日志并核对交易所持仓".into())
                });
            }
            BotControlAction::Rebalance { reply, .. } => {
                let _ = reply.send(Err("CTA 趋势策略不支持重建网格操作".into()));
            }
            BotControlAction::Reverse { reply, .. } => {
                let _ = reply.send(Err(
                    "CTA 趋势策略不支持手动一键反手，请等待趋势信号或手动平仓".into(),
                ));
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
            BotControlAction::Shutdown { removing, reply } => {
                self.state.request_shutdown();
                let paused = self.state.pause_for_shutdown().await;
                if removing {
                    let (symbol, is_paper) = {
                        let cfg = self.state.config.read().await;
                        (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
                    };
                    if is_paper {
                        self.paper_stop_order = None;
                        self.state.active_orders.write().await.clear();
                    } else {
                        self.cancel_live_stop_loss(&symbol).await;
                    }
                }
                self.persist_runtime_state().await;
                if paused.is_ok() {
                    let _ = self.state.commit_shutdown_recovery().await;
                }
                let _ = reply.send(paused.map_err(|e| e.to_string()));
            }
        }
    }

    pub(crate) async fn apply_config_update(
        &mut self,
        config: AppConfig,
    ) -> std::result::Result<(), String> {
        config.validate().map_err(|e| e.to_string())?;
        let next_t_cfg = config
            .trend_config()
            .cloned()
            .ok_or_else(|| "缺少 CTA 趋势配置".to_string())?;
        let prev_cfg = self.state.config.read().await.clone();
        let mode_changed = prev_cfg.exchange.is_paper() != config.exchange.is_paper();
        let symbol_changed = prev_cfg.exchange.symbol != config.exchange.symbol;
        let credentials_changed = prev_cfg.exchange.api_key != config.exchange.api_key
            || prev_cfg.exchange.api_secret != config.exchange.api_secret
            || prev_cfg.exchange.recv_window != config.exchange.recv_window;
        let current = &self.rt.active_config;

        if self.rt.position_state != TrendPositionState::Flat
            && (mode_changed
                || symbol_changed
                || current.template != next_t_cfg.template
                || current.kline_interval != next_t_cfg.kline_interval
                || current.direction != next_t_cfg.direction)
        {
            return Err(
                "持仓期间仅允许修改止损/移动止盈/风险参数；修改趋势模板、K线周期、方向、交易对或模式需先平仓"
                    .into(),
            );
        }

        let kline_or_template_changed = symbol_changed
            || mode_changed
            || current.template != next_t_cfg.template
            || current.kline_interval != next_t_cfg.kline_interval
            || current.atr_period != next_t_cfg.atr_period
            || current.sizing != next_t_cfg.sizing
            || current.adx_filter.as_ref().map(|f| f.period)
                != next_t_cfg.adx_filter.as_ref().map(|f| f.period);
        let stop_changed = current.stop_atr_mult != next_t_cfg.stop_atr_mult
            || current.trailing_activation_pct != next_t_cfg.trailing_activation_pct
            || current.trailing_callback_pct != next_t_cfg.trailing_callback_pct
            || current.trailing_atr_mult != next_t_cfg.trailing_atr_mult;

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
                self.paper_stop_order = None;
                self.state.active_orders.write().await.clear();
                let _ = self.state.pause_trading().await;
            }
        }
        self.rt.active_config = next_t_cfg.clone();
        self.evaluator.update_live_config(next_t_cfg);
        self.state
            .save_runtime_config(config)
            .await
            .map_err(|e| e.to_string())?;
        if mode_changed {
            self.state.refresh_current_scope().await;
        }

        if kline_or_template_changed {
            self.setup_kline_subscription().await;
        }
        if stop_changed && self.rt.position_state != TrendPositionState::Flat {
            let rules = self.state.rules.read().await.clone();
            if let Some(entry_px) = self.rt.entry_price {
                self.rt.stop_loss_price = compute_initial_stop_price(
                    self.rt.position_state,
                    entry_px,
                    self.rt.entry_atr.or(self.rt.indicators.atr),
                    self.rt.indicators.supertrend,
                    &self.rt.active_config,
                    &rules,
                );
            }
            if is_paper {
                self.refresh_paper_stop_order(&symbol);
            } else {
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .unwrap_or_else(|| self.rt.entry_price.unwrap_or(Decimal::ONE));
                match self.sync_live_stop_loss(&symbol, &rules, mark).await {
                    Ok(Some(fallback)) => {
                        self.handle_live_closing_response(
                            &symbol,
                            fallback,
                            TrendEventKind::StopLoss,
                            "热修改止损立即触发兜底市价平仓",
                        )
                        .await;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        error!(%symbol, %err, "CTA 热修改止损挂单失败");
                        self.state
                            .add_log("ERROR", format!("CTA 热修改止损挂单失败：{err}"))
                            .await;
                    }
                }
            }
        }
        self.persist_runtime_state().await;
        Ok(())
    }
}
