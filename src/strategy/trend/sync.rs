use super::signals::*;
use super::TrendTradingEngine;
use crate::config::AppConfig;
use crate::exchange::ws::UserDataScope;
use crate::strategy::core::ExecutionContext;
use crate::telegram::TrendEventKind;
use crate::types::{BotControlAction, BotStatus, TradingMode, TrendPositionState};
use chrono::Utc;
use rust_decimal::Decimal;
use std::sync::Arc;
use tracing::error;

impl TrendTradingEngine {
    pub(super) async fn sync_cycle(&mut self) {
        let cfg = self.state.config.read().await.clone();
        if cfg.exchange.is_paper() || self.state.is_shutting_down() || !self.runtime_loaded {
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
        if self.rt.pending_close.is_some() {
            if !self.reconcile_pending_close(&symbol).await.unwrap_or(false) {
                let _ = self.state.pause_trading().await;
            }
            return;
        }
        if self.rt.position_state != TrendPositionState::Flat && pos.size.is_zero() {
            match self.reconcile_triggered_stop(&symbol, true).await {
                Ok(true) => return,
                Err(err) => {
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log("WARN", format!("CTA 止损成交待核对：{err}"))
                        .await;
                    return;
                }
                Ok(false) => {}
            }
            self.rt.clear_position(Some("外部已平仓，本地重置".into()));
            self.persist_runtime_state().await;
        } else if self.rt.position_state != TrendPositionState::Flat
            && !pos.size.is_zero()
            && self.rt.effective_stop_price().is_some()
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
                match self.reconcile_triggered_stop(&symbol, false).await {
                    Ok(true) => return,
                    Err(err) => {
                        let _ = self.state.pause_trading().await;
                        self.state
                            .add_log("WARN", format!("CTA 现有止损状态待核对：{err}"))
                            .await;
                        return;
                    }
                    Ok(false) => {}
                }
                if *self.state.status.read().await != BotStatus::Running {
                    return;
                }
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
                let result = self.resume(expected_mode, expected_epoch).await;
                let _ = reply.send(result.map_err(|err| err.to_string()));
            }
            BotControlAction::CloseRound {
                expected_mode,
                reply,
            } => {
                if !self.runtime_loaded {
                    let _ = reply.send(Err("CTA 运行状态尚未读取，无法确认待平仓位".into()));
                    return;
                }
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
                let paused = self.state.pause_trading().await;
                let saved = self.save_runtime_state().await;
                let _ = reply.send(if ok {
                    paused.and(saved).map_err(|err| err.to_string())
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
            BotControlAction::UpdateGlobalConfig {
                config,
                force_skip_old_cancel,
                reply,
            } => {
                let mut updated = self.state.config.read().await.clone();
                config.apply_to(&mut updated);
                let res = self
                    .apply_config_update_with_options(updated, force_skip_old_cancel)
                    .await;
                let _ = reply.send(res);
            }
            BotControlAction::Shutdown { removing, reply } => {
                self.state.request_shutdown();
                let paused = self.state.pause_for_shutdown().await;
                let mut cleanup = Ok(());
                if removing {
                    let (symbol, is_paper) = {
                        let cfg = self.state.config.read().await;
                        (cfg.exchange.symbol.clone(), cfg.exchange.is_paper())
                    };
                    if is_paper {
                        self.paper_stop_order = None;
                        self.state.active_orders.write().await.clear();
                    } else {
                        cleanup = self.cancel_live_stop_loss(&symbol).await;
                    }
                }
                let saved = self.save_runtime_state().await;
                let result = match paused.and(cleanup).and(saved) {
                    Ok(()) => self.state.commit_shutdown_recovery().await,
                    Err(err) => Err(err),
                };
                let _ = reply.send(result.map_err(|e| e.to_string()));
            }
        }
    }

    async fn resume(&mut self, mode: TradingMode, epoch: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.state.config.read().await.exchange.trading_mode() == mode
                && self.state.pause_epoch() == epoch,
            "策略运行模式或暂停状态已改变"
        );
        if self.runtime_loaded && mode == TradingMode::Live {
            self.save_runtime_state().await?;
        }
        if !self.runtime_loaded || mode == TradingMode::Live {
            Box::pin(self.initialize()).await?;
            self.state
                .global_position_ready
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.state.check_global_position_limit().await;
        } else {
            self.setup_kline_subscription().await;
        }
        anyhow::ensure!(self.rt.pending_close.is_none(), "上次 CTA 平仓单仍待核对");
        if self.rt.position_state == TrendPositionState::Flat {
            self.rt.ignore_signals_until_close_ms = Some(
                Utc::now()
                    .timestamp_millis()
                    .max(self.rt.last_processed_kline_close_ms.unwrap_or(0)),
            );
        }
        self.save_runtime_state().await?;
        self.state.resume_trading_in_mode(mode, epoch).await
    }

    pub(crate) async fn apply_config_update(
        &mut self,
        config: AppConfig,
    ) -> std::result::Result<(), String> {
        self.apply_config_update_with_options(config, false).await
    }

    pub(crate) async fn apply_config_update_with_options(
        &mut self,
        config: AppConfig,
        force_skip_old_cancel: bool,
    ) -> std::result::Result<(), String> {
        if !self.runtime_loaded {
            return Err("CTA 运行状态尚未读取，无法修改持仓参数".into());
        }
        config.validate().map_err(|e| e.to_string())?;
        let next_t_cfg = config
            .trend_config()
            .cloned()
            .ok_or_else(|| "缺少 CTA 趋势配置".to_string())?;
        let prev_cfg = self.state.config.read().await.clone();
        let mode_changed = prev_cfg.exchange.is_paper() != config.exchange.is_paper();
        let symbol_changed = prev_cfg.exchange.symbol != config.exchange.symbol;
        let api_credentials_changed = prev_cfg.exchange.api_key != config.exchange.api_key
            || prev_cfg.exchange.api_secret != config.exchange.api_secret;
        let credentials_changed =
            api_credentials_changed || prev_cfg.exchange.recv_window != config.exchange.recv_window;
        let current = &self.rt.active_config;
        let allow_forced_mode_clear = force_skip_old_cancel
            && mode_changed
            && !prev_cfg.exchange.is_paper()
            && !symbol_changed;

        if self.rt.position_state != TrendPositionState::Flat
            && ((mode_changed && !allow_forced_mode_clear)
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
        let stop_atr_changed = current.stop_atr_mult != next_t_cfg.stop_atr_mult;
        let trailing_changed = current.trailing_activation_pct
            != next_t_cfg.trailing_activation_pct
            || current.trailing_callback_pct != next_t_cfg.trailing_callback_pct
            || current.trailing_atr_mult != next_t_cfg.trailing_atr_mult;
        let stop_changed = stop_atr_changed || trailing_changed;

        let symbol = config.exchange.symbol.clone();
        let is_paper = config.exchange.is_paper();
        let next_sync = config.exchange.sync_interval_secs.max(1);
        if next_sync != self.sync_interval_secs {
            self.sync_interval_secs = next_sync;
            self.sync_interval_changed = true;
        }
        if mode_changed || symbol_changed || credentials_changed {
            if (mode_changed || api_credentials_changed)
                && !prev_cfg.exchange.is_paper()
                && (self.rt.active_stop_algo_id.is_some()
                    || !self.state.active_orders.read().await.is_empty())
            {
                if let Err(err) = self.cancel_live_stop_loss(&prev_cfg.exchange.symbol).await {
                    if !force_skip_old_cancel {
                        tracing::warn!(
                            symbol = %prev_cfg.exchange.symbol,
                            %err,
                            "CTA 旧凭证止损单撤销失败"
                        );
                        return Err(
                            "Could not cancel old managed orders; configuration unchanged".into(),
                        );
                    }
                    self.rt.active_stop_algo_id = None;
                    self.rt.active_stop_client_algo_id = None;
                    self.state.active_orders.write().await.clear();
                    let _ = self.state.pause_trading().await;
                    let msg = "旧 API 凭证无法撤销 CTA 条件止损单，已按用户确认强制清除本地挂单记录并暂停策略；请务必手动核实交易所挂单";
                    tracing::warn!(symbol = %prev_cfg.exchange.symbol, "{msg}");
                    self.state.add_log("WARN", msg).await;
                }
            }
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
                if self.rt.position_state != TrendPositionState::Flat {
                    self.rt
                        .clear_position(Some("强制切换运行模式重置本地状态".into()));
                }
                self.paper_stop_order = None;
                self.state.active_orders.write().await.clear();
                *self.state.position.write().await = crate::types::PositionInfo::default();
                let _ = self.state.pause_trading().await;
            } else if api_credentials_changed {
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
            let prev_sl = self.rt.stop_loss_price;
            let prev_tr = self.rt.trailing_stop_price;
            let prev_algo_id = self.rt.active_stop_algo_id;
            let mark = self
                .resolve_mark_price(&symbol)
                .await
                .or(self.rt.trailing_extreme_price)
                .unwrap_or_else(|| self.rt.entry_price.unwrap_or(Decimal::ONE));
            let atr = self.rt.entry_atr.or(self.rt.indicators.atr);
            if trailing_changed {
                if self.rt.active_config.trailing_callback_pct.is_none()
                    && self.rt.active_config.trailing_atr_mult.is_none()
                {
                    self.rt.trailing_stop_price = None;
                } else if let (Some(entry_px), Some(extreme)) =
                    (self.rt.entry_price, self.rt.trailing_extreme_price)
                {
                    self.rt.trailing_stop_price = compute_trailing_stop_price(
                        self.rt.position_state,
                        entry_px,
                        extreme,
                        atr,
                        &self.rt.active_config,
                        &rules,
                    );
                }
            }
            if let Some(entry_px) = self.rt.entry_price {
                self.rt.stop_loss_price = recompute_active_stop_loss_on_config_update(
                    self.rt.position_state,
                    entry_px,
                    mark,
                    prev_sl,
                    stop_atr_changed,
                    atr,
                    self.rt.indicators.supertrend,
                    self.rt.indicators.supertrend_dir.as_deref(),
                    &self.rt.active_config,
                    &rules,
                );
            }
            if is_paper {
                self.refresh_paper_stop_order(&symbol);
            } else {
                match self.sync_live_stop_loss(&symbol, &rules, mark).await {
                    Ok(Some(fallback)) => {
                        if !self
                            .handle_live_closing_response(
                                &symbol,
                                fallback,
                                TrendEventKind::StopLoss,
                                "热修改止损立即触发兜底市价平仓",
                            )
                            .await
                        {
                            return Err("热修改止损触发平仓，成交仍待核对".into());
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        if prev_algo_id.is_some() && self.rt.active_stop_algo_id == prev_algo_id {
                            self.rt.stop_loss_price = prev_sl;
                            self.rt.trailing_stop_price = prev_tr;
                        }
                        error!(%symbol, %err, "CTA 热修改止损挂单失败");
                        self.state
                            .add_log("ERROR", format!("CTA 热修改止损挂单失败：{err}"))
                            .await;
                        self.persist_runtime_state().await;
                        return Err(err.to_string());
                    }
                }
            }
        }
        self.save_runtime_state()
            .await
            .map_err(|err| err.to_string())
    }
}
