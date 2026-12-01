use super::orders::*;
use super::MartingaleTradingEngine;
use crate::config::{AppConfig, StrategyType};
use crate::exchange::ws::UserDataScope;
use crate::exchange::{BinanceAlgoOrderResponse, BinanceOrderResponse};
use crate::strategy::core::ExecutionContext;
use crate::telegram::MartingaleRoundOutcome;
use crate::types::{
    BotControlAction, BotStatus, MartingalePhase, OrderPurpose, TradeRecord, TradingMode,
};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashSet;
use std::sync::Arc;

impl MartingaleTradingEngine {
    pub(super) async fn adopt_open_live_orders(&self, open_orders: &[BinanceOrderResponse]) {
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

    pub(super) async fn check_and_handle_offline_exit(
        &mut self,
        symbol: &str,
        open_algos: &[BinanceAlgoOrderResponse],
    ) -> anyhow::Result<bool> {
        if let Some(tp_cid) = self.rt.active_tp_client_order_id.clone() {
            if let Some(ord) = self
                .client
                .lookup_order_by_client_id(symbol, &tp_cid)
                .await?
            {
                if ord.is_terminal() && ord.executed_qty > Decimal::ZERO {
                    anyhow::ensure!(
                        self.handle_live_closing_order(
                            symbol,
                            ord,
                            MartingaleRoundOutcome::TakeProfit,
                            "固定止盈",
                        )
                        .await,
                        "马丁止盈成交待核对"
                    );
                    return Ok(true);
                }
            }
        }
        let tracked_algo_id = self.rt.active_stop_algo_id;
        let tracked_sl_cid = self.rt.active_stop_client_algo_id.clone();
        if tracked_algo_id.is_some() || tracked_sl_cid.is_some() {
            let still_open = open_algos.iter().any(|a| {
                a.is_open()
                    && (tracked_algo_id.is_some_and(|id| id == a.algo_id)
                        || tracked_sl_cid
                            .as_deref()
                            .is_some_and(|cid| !cid.is_empty() && cid == a.client_algo_id))
            });
            if !still_open {
                if let Some(algo) = self
                    .client
                    .get_algo_order(symbol, tracked_algo_id, tracked_sl_cid.as_deref())
                    .await?
                {
                    anyhow::ensure!(
                        algo.symbol == symbol
                            && tracked_algo_id.is_none_or(|id| id == algo.algo_id)
                            && tracked_sl_cid
                                .as_deref()
                                .is_none_or(|cid| cid == algo.client_algo_id),
                        "马丁硬止损单身份不一致"
                    );
                    if algo.is_triggered() {
                        self.reconcile_stop_fill(symbol, &algo).await?;
                        return Ok(true);
                    }
                    anyhow::ensure!(algo.is_terminal() || algo.is_open(), "马丁止损单状态待核对");
                }
            }
        }
        Ok(false)
    }

    async fn reconcile_stop_fill(
        &mut self,
        symbol: &str,
        algo: &BinanceAlgoOrderResponse,
    ) -> anyhow::Result<()> {
        let order = self.resolve_triggered_stop_order(symbol, algo).await?;
        anyhow::ensure!(
            self.handle_live_closing_order(
                symbol,
                order,
                MartingaleRoundOutcome::StopLoss,
                "硬止损"
            )
            .await,
            "马丁硬止损成交待核对"
        );
        Ok(())
    }

    pub(super) async fn sync_cycle(&mut self) {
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
        if self.rt.pending_close.is_some() {
            self.adopt_open_live_orders(&leg_open).await;
            if let Err(err) = self.reconcile_pending_close(&symbol).await {
                let _ = self.state.pause_trading().await;
                tracing::warn!(%symbol, %err, "马丁平仓单待核对");
            }
            return;
        }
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
            let tracked_algo_id = self.rt.active_stop_algo_id;
            let tracked_sl_cid = self.rt.active_stop_client_algo_id.clone();
            if tracked_algo_id.is_some() || tracked_sl_cid.is_some() {
                let tracked_open = open_algos.iter().any(|a| {
                    a.is_open()
                        && (tracked_algo_id.is_some_and(|id| id == a.algo_id)
                            || tracked_sl_cid
                                .as_deref()
                                .is_some_and(|cid| !cid.is_empty() && cid == a.client_algo_id))
                });
                if open_algos_res.is_ok() && !tracked_open {
                    match self
                        .client
                        .get_algo_order(&symbol, tracked_algo_id, tracked_sl_cid.as_deref())
                        .await
                    {
                        Ok(Some(algo)) => {
                            if algo.symbol != symbol
                                || tracked_algo_id.is_some_and(|id| id != algo.algo_id)
                                || tracked_sl_cid
                                    .as_deref()
                                    .is_some_and(|cid| cid != algo.client_algo_id)
                            {
                                let _ = self.state.pause_trading().await;
                                self.state
                                    .add_log("ERROR", "马丁硬止损条件单身份不一致，已安全暂停")
                                    .await;
                                return;
                            }
                            if algo.is_triggered() {
                                if let Err(err) = self.reconcile_stop_fill(&symbol, &algo).await {
                                    let _ = self.state.pause_trading().await;
                                    self.state
                                        .add_log("ERROR", format!("马丁止损成交待核对：{err}"))
                                        .await;
                                }
                                return;
                            } else if algo.is_terminal() {
                                self.rt.active_stop_algo_id = None;
                                self.rt.active_stop_client_algo_id = None;
                                if *self.state.status.read().await != BotStatus::Running
                                    || pos.size.is_zero()
                                {
                                    self.persist_runtime_state().await;
                                }
                            }
                        }
                        Ok(None) => {
                            self.rt.active_stop_algo_id = None;
                            self.rt.active_stop_client_algo_id = None;
                            if *self.state.status.read().await != BotStatus::Running
                                || pos.size.is_zero()
                            {
                                self.persist_runtime_state().await;
                            }
                        }
                        Err(_) => {}
                    }
                }
            }

            if open_algos_res.is_ok()
                && !pos.size.is_zero()
                && self.rt.active_stop_algo_id.is_none()
                && self.rt.active_stop_client_algo_id.is_none()
                && *self.state.status.read().await == BotStatus::Running
                && super::ladder::compute_stop_loss_price(
                    self.rt.base_entry_price.unwrap_or(Decimal::ZERO),
                    &self.rt.active_round_config,
                    &rules,
                )
                .is_some()
            {
                let mark = self
                    .resolve_mark_price(&symbol)
                    .await
                    .unwrap_or(pos.mark_price);
                match self
                    .ensure_live_algo_sl_present(&symbol, &rules, mark, &open_algos)
                    .await
                {
                    Ok(Some(fallback_order)) => {
                        self.handle_live_closing_order(
                            &symbol,
                            fallback_order,
                            MartingaleRoundOutcome::StopLoss,
                            "硬止损",
                        )
                        .await;
                        return;
                    }
                    Ok(None) => {
                        self.persist_runtime_state().await;
                    }
                    Err(err) => {
                        tracing::error!(%symbol, %err, "马丁周期对账补挂硬止损单失败");
                        self.persist_runtime_state().await;
                        return;
                    }
                }
            }

            // Detect external liquidation or manual position closure while in an active round.
            if pos.size.is_zero() {
                let _ = self.state.pause_trading().await;
                let Ok(_) = open_algos_res else {
                    return;
                };
                match self
                    .check_and_handle_offline_exit(&symbol, &open_algos)
                    .await
                {
                    Ok(false) => {}
                    _ => return,
                }
                if !self
                    .cancel_open_orders_matching(&symbol, false, true, |_| true)
                    .await
                {
                    return;
                }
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

    pub(super) async fn record_live_trade_from_response(
        &mut self,
        resp: &BinanceOrderResponse,
        price: Decimal,
        qty: Decimal,
        is_maker: bool,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) -> bool {
        let direction = self.rt.active_round_config.direction;
        if resp.order_id > 0 {
            self.pnl_reconciler
                .record_order_id(resp.client_order_id.clone(), resp.order_id);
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
        let recorded = self
            .state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, None)
            .await;
        if recorded && cycle_profit.is_none() {
            let rate = if is_maker { dec!(0.0002) } else { dec!(0.0005) };
            self.rt.round_fees += price.saturating_mul(qty).saturating_mul(rate);
        }
        recorded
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
                let res = self.handle_resume(expected_mode, expected_epoch).await;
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
        }
    }

    pub(super) async fn handle_close_round(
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
        if is_paper
            && matches!(
                self.rt.phase,
                MartingalePhase::Idle | MartingalePhase::WaitingEntry
            )
            && self.rt.position_qty.is_zero()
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
            if qty > Decimal::ZERO {
                let est = self.estimate_round_net_pnl_before_close(close_price, qty, dec!(0.0005));
                let (pnl, fee) = self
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
                    .ok_or_else(|| "模拟平仓成交未能保存，保留当前轮次".to_string())?;
                self.rt.round_realized_pnl = self.rt.round_realized_pnl.saturating_add(pnl);
                self.rt.round_fees = self.rt.round_fees.saturating_add(fee);
            }
            self.cancel_open_orders_matching(&symbol, true, true, |_| true)
                .await;
            let net_pnl = self.rt.round_realized_pnl - self.rt.round_fees;
            self.settle_round(&symbol, true, MartingaleRoundOutcome::ManualClose, net_pnl)
                .await;
            Ok(())
        } else {
            let result = self
                .close_live_leg_market(&symbol, MartingaleRoundOutcome::ManualClose, "手动结清")
                .await
                .map_err(|e| format!("手动结清本轮失败：{e}"));
            let paused = self.state.pause_trading().await;
            let saved = self.save_runtime_state().await;
            result.and(paused.and(saved).map_err(|err| err.to_string()))
        }
    }

    pub(super) async fn handle_resume(
        &mut self,
        expected_mode: TradingMode,
        expected_epoch: u64,
    ) -> std::result::Result<(), String> {
        let cfg = self.state.config.read().await.clone();
        if expected_mode == TradingMode::Unknown
            || cfg.exchange.trading_mode() != expected_mode
            || self.state.pause_epoch() != expected_epoch
        {
            return Err("策略运行模式或暂停状态已改变".into());
        }
        if self.runtime_load_failed {
            let m_cfg = cfg.martingale_config().cloned().unwrap_or_default();
            self.load_runtime_state_from_db(&m_cfg)
                .await
                .map_err(|e| format!("读取马丁运行状态失败：{e}"))?;
        }
        if self.rt.pending_close.is_some() {
            return Err("上次马丁平仓单仍待核对".into());
        }

        let symbol = cfg.exchange.symbol.clone();
        if cfg.exchange.is_paper() {
            self.state
                .resume_trading_in_mode(expected_mode, expected_epoch)
                .await
                .map_err(|e| e.to_string())?;
            let rules = self.state.rules.read().await.clone();
            self.refresh_paper_stop_order(&symbol, &rules);
            if self.rt.phase == MartingalePhase::ActiveRound {
                self.replenish_safety_and_tp(&symbol, &rules, true).await;
            } else {
                self.persist_runtime_state().await;
            }
            return Ok(());
        }

        let leg = cfg.leg_scope();
        let (rules, pos, _) = self
            .sync_rules_and_leg_position(&symbol, leg, false)
            .await
            .map_err(|e| format!("恢复前同步持仓与交易规则失败：{e}"))?;
        let open_orders = ExecutionContext::filter_open_orders_for_leg(
            self.client
                .get_open_orders(&symbol)
                .await
                .map_err(|e| format!("恢复前查询挂单失败：{e}"))?,
            leg,
        );
        let open_algos: Vec<_> = self
            .client
            .get_open_algo_orders(&symbol)
            .await
            .map_err(|e| format!("恢复前查询条件止损单失败：{e}"))?
            .into_iter()
            .filter(|a| a.matches_leg(leg))
            .collect();
        self.adopt_open_live_orders(&open_orders).await;
        self.state
            .global_position_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.state.check_global_position_limit().await;

        let pos_qty = pos.size.abs();
        match self.rt.phase {
            MartingalePhase::Idle | MartingalePhase::WaitingEntry => {
                if pos_qty > Decimal::ZERO {
                    return Err(format!(
                        "恢复核对发现 {symbol} {} 腿存在未记录马丁持仓 ({})，请先人工核对",
                        leg.as_str(),
                        pos_qty.normalize()
                    ));
                }
            }
            MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit => {
                if pos_qty.is_zero() {
                    let settled_offline = self
                        .check_and_handle_offline_exit(&symbol, &open_algos)
                        .await
                        .map_err(|e| format!("恢复核对离线平仓失败：{e}"))?;
                    if !settled_offline {
                        let _ = self
                            .cancel_open_orders_matching(&symbol, false, true, |_| true)
                            .await;
                        return Err(format!(
                            "恢复核对发现 {symbol} 交易所已空仓但本地仍处于持仓轮次，请先核对"
                        ));
                    }
                    if self.state.pause_epoch() != expected_epoch {
                        self.save_runtime_state().await.map_err(|e| e.to_string())?;
                        return Err("离线平仓已结清本轮并触发暂停规则，策略保持暂停".into());
                    }
                } else {
                    let diff = (pos_qty - self.rt.position_qty).abs();
                    let tol = rules
                        .step_size
                        .max(self.rt.position_qty * super::SAFETY_SYNC_GRACE_EPSILON_FACTOR);
                    if diff > tol {
                        return Err(format!(
                            "恢复核对发现 {symbol} 持仓数量偏差过大（交易所={}, 本地={}）",
                            pos_qty.normalize(),
                            self.rt.position_qty.normalize()
                        ));
                    }
                    let mark = self
                        .resolve_mark_price(&symbol)
                        .await
                        .unwrap_or(pos.mark_price);
                    match self
                        .ensure_live_algo_sl_present(&symbol, &rules, mark, &open_algos)
                        .await
                    {
                        Ok(Some(fallback_order)) => {
                            let settled = self
                                .handle_live_closing_order(
                                    &symbol,
                                    fallback_order,
                                    MartingaleRoundOutcome::StopLoss,
                                    "硬止损",
                                )
                                .await;
                            if !settled {
                                return Err(
                                    "恢复时触发硬止损兜底平仓但尚未结清，策略保持暂停".into()
                                );
                            }
                            if self.state.pause_epoch() != expected_epoch {
                                return Err("恢复时已触发硬止损结清并按配置保持暂停".into());
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            self.persist_runtime_state().await;
                            return Err(format!("恢复时补挂硬止损单失败：{err}"));
                        }
                    }
                }
            }
            MartingalePhase::RoundSettling => {
                if pos_qty.is_zero() {
                    self.rt.reset_for_next_round();
                } else {
                    return Err("上次马丁结清尚未完成且仍有持仓，无法恢复".into());
                }
            }
        }

        self.save_runtime_state().await.map_err(|e| e.to_string())?;
        self.state
            .resume_trading_in_mode(expected_mode, expected_epoch)
            .await
            .map_err(|e| e.to_string())?;
        if self.rt.phase == MartingalePhase::ActiveRound {
            self.replenish_safety_and_tp(&symbol, &rules, false).await;
        }
        Ok(())
    }

    pub(super) async fn apply_config_update(
        &mut self,
        config: AppConfig,
    ) -> std::result::Result<(), String> {
        self.apply_config_update_with_options(config, false).await
    }

    pub(super) async fn apply_config_update_with_options(
        &mut self,
        config: AppConfig,
        force_skip_old_cancel: bool,
    ) -> std::result::Result<(), String> {
        config.validate().map_err(|e| e.to_string())?;
        let m_cfg = config
            .martingale_config()
            .cloned()
            .ok_or_else(|| "缺少马丁格尔配置".to_string())?;
        let prev_cfg = self.state.config.read().await.clone();
        let mode_changed = prev_cfg.exchange.is_paper() != config.exchange.is_paper();
        let symbol_changed = prev_cfg.exchange.symbol != config.exchange.symbol;
        let api_credentials_changed = prev_cfg.exchange.api_key != config.exchange.api_key
            || prev_cfg.exchange.api_secret != config.exchange.api_secret;
        let credentials_changed =
            api_credentials_changed || prev_cfg.exchange.recv_window != config.exchange.recv_window;
        let allow_forced_mode_clear = force_skip_old_cancel
            && mode_changed
            && !prev_cfg.exchange.is_paper()
            && !symbol_changed;
        if (symbol_changed || (mode_changed && !allow_forced_mode_clear))
            && self.rt.position_qty > Decimal::ZERO
        {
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
            let has_tracked_orders = !self.state.active_orders.read().await.is_empty()
                || self.rt.active_stop_algo_id.is_some();
            if (mode_changed || api_credentials_changed)
                && (prev_cfg.exchange.is_paper() || has_tracked_orders || mode_changed)
            {
                let canceled = self
                    .cancel_open_orders_matching(
                        &prev_cfg.exchange.symbol,
                        prev_cfg.exchange.is_paper(),
                        true,
                        |_| true,
                    )
                    .await;
                if !canceled && !prev_cfg.exchange.is_paper() {
                    if !force_skip_old_cancel {
                        return Err(
                            "Could not cancel old managed orders; configuration unchanged".into(),
                        );
                    }
                    self.state.active_orders.write().await.clear();
                    self.rt.active_safety_client_order_ids.clear();
                    self.rt.active_tp_client_order_id = None;
                    self.rt.active_base_client_order_id = None;
                    self.rt.active_stop_algo_id = None;
                    self.rt.active_stop_client_algo_id = None;
                    let _ = self.state.pause_trading().await;
                    let msg = "旧 API 凭证无法撤销马丁历史挂单，已按用户确认强制清除本地挂单记录并暂停策略；请务必手动核实交易所挂单";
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
                self.rt.reset_for_next_round();
                self.paper_stop_order = None;
                self.state.active_orders.write().await.clear();
                *self.state.position.write().await = crate::types::PositionInfo::default();
                let _ = self.state.pause_trading().await;
            } else if api_credentials_changed {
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
