use super::signals::*;
use super::TrendTradingEngine;
use crate::config::AppConfig;
use crate::exchange::ws::UserDataScope;
use crate::strategy::core::ExecutionContext;
use crate::telegram::TrendEventKind;
use crate::types::{BotControlAction, BotStatus, GridDirection, TradingMode, TrendPositionState};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use tracing::error;

impl TrendTradingEngine {
    pub(super) async fn sync_cycle(&mut self) {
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
