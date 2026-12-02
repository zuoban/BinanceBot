use super::orders::*;
use super::signals::*;
use super::TrendTradingEngine;
use crate::config::StrategyType;
use crate::exchange::client::NewMarketOrderRequest;
use crate::exchange::BinanceOrderResponse;
use crate::strategy::core::RiskGuardEvaluator;
use crate::strategy::precision::SymbolRules;
use crate::telegram::{TrendEventKind, TrendTradeNotification};
use crate::types::{BotStatus, GridDirection, TradeRecord, TradingMode, TrendPositionState};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::error;

impl TrendTradingEngine {
    pub(super) async fn execute_signal_action(
        &mut self,
        action: TrendSignalAction,
        signal_price: Decimal,
    ) {
        let cfg = self.state.config.read().await.clone();
        let symbol = cfg.exchange.symbol.clone();
        let is_paper = cfg.exchange.is_paper();
        let rules = self.state.rules.read().await.clone();

        match action {
            TrendSignalAction::Hold => {
                if self.rt.position_state != TrendPositionState::Flat {
                    self.maybe_ratchet_supertrend_stop(&symbol, &rules, is_paper, signal_price)
                        .await;
                }
            }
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

    pub(super) async fn maybe_ratchet_supertrend_stop(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        is_paper: bool,
        close_price: Decimal,
    ) {
        let Some(band_sl) = compute_supertrend_band_stop_candidate(
            self.rt.position_state,
            close_price,
            self.rt.indicators.supertrend,
            self.rt.indicators.supertrend_dir.as_deref(),
            &self.rt.active_config,
            rules,
        ) else {
            return;
        };
        let candidate = match (self.rt.position_state, self.rt.effective_stop_price()) {
            (TrendPositionState::Long, Some(cur)) => cur.max(band_sl),
            (TrendPositionState::Short, Some(cur)) => cur.min(band_sl),
            (_, None) => band_sl,
            (TrendPositionState::Flat, _) => return,
        };
        let atr = self.rt.entry_atr.or(self.rt.indicators.atr);
        if !should_move_stop_loss(
            self.rt.position_state,
            self.rt.stop_loss_price,
            candidate,
            atr,
            self.rt.active_config.sl_update_debounce_pct,
        ) {
            return;
        }
        let prev_sl = self.rt.stop_loss_price;
        let prev_algo_id = self.rt.active_stop_algo_id;
        self.rt.stop_loss_price = Some(candidate);
        if is_paper {
            self.refresh_paper_stop_order(symbol);
            self.state
                .add_log(
                    "INFO",
                    format!(
                        "CTA Supertrend 轨道止损已同步收紧至 {}",
                        candidate.normalize()
                    ),
                )
                .await;
            if let Some(mark_price) = self.resolve_mark_price(symbol).await {
                if self
                    .paper_stop_order
                    .as_ref()
                    .is_some_and(|stop| stop.is_triggered(mark_price))
                {
                    self.close_position(
                        symbol.to_string(),
                        rules.clone(),
                        true,
                        mark_price,
                        TrendEventKind::StopLoss,
                        "同步 Supertrend 轨道止损立即触发平仓",
                    )
                    .await;
                }
            }
        } else {
            let mark_price = self.resolve_mark_price(symbol).await.unwrap_or(close_price);
            match self.sync_live_stop_loss(symbol, rules, mark_price).await {
                Ok(Some(fallback_resp)) => {
                    self.handle_live_closing_response(
                        symbol,
                        fallback_resp,
                        TrendEventKind::StopLoss,
                        "同步 Supertrend 轨道止损立即触发市价平仓",
                    )
                    .await;
                }
                Ok(None) => {
                    self.state
                        .add_log(
                            "INFO",
                            format!(
                                "CTA Supertrend 轨道止损已同步收紧至 {}",
                                candidate.normalize()
                            ),
                        )
                        .await;
                }
                Err(err) => {
                    if prev_algo_id.is_some() && self.rt.active_stop_algo_id == prev_algo_id {
                        self.rt.stop_loss_price = prev_sl;
                    }
                    error!(%symbol, %err, "CTA 同步 Supertrend 轨道止损单失败");
                    self.state
                        .add_log(
                            "ERROR",
                            format!("CTA 同步 Supertrend 轨道止损单失败：{err}"),
                        )
                        .await;
                }
            }
        }
    }

    pub(super) async fn open_position(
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

    pub(super) async fn close_position(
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
        if !is_paper && self.rt.pending_close.is_some() {
            return self.reconcile_pending_close(&symbol).await.unwrap_or(false);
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
                let Some((realized, fee)) = self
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
                else {
                    self.closing_in_flight = false;
                    return false;
                };
                let net_pnl = realized - self.rt.entry_fees - fee;
                self.finalize_close(&symbol, close_dir, kind, mark_price, qty, net_pnl, reason)
                    .await;
            } else {
                self.rt.clear_position(Some(reason.to_string()));
            }
            self.paper_stop_order = None;
            true
        } else {
            // Keep hard STOP_MARKET alive until after the closing market order succeeds
            // (eliminates any naked window if position sync or market close fails).
            let synced_qty = match self.fresh_close_quantity(&symbol, close_dir).await {
                Ok(qty) => qty,
                Err(err) => {
                    warn_slippage_if_none(&symbol, &anyhow::anyhow!("平仓前同步持仓失败: {err:?}"));
                    self.closing_in_flight = false;
                    return false;
                }
            };
            if synced_qty.is_zero() {
                self.closing_in_flight = false;
                match self.reconcile_triggered_stop(&symbol, true).await {
                    Ok(true) => return self.rt.position_state == TrendPositionState::Flat,
                    Ok(false) => {}
                    Err(_) => return false,
                }
                self.rt.clear_position(Some(reason.to_string()));
                return self.save_runtime_state().await.is_ok();
            }
            let qty_str = rules.format_market_quantity(synced_qty);
            let cid = exit_client_id();
            self.rt.pending_close = Some((cid.clone(), kind));
            if self.save_runtime_state().await.is_err() {
                self.rt.pending_close = None;
                self.closing_in_flight = false;
                return false;
            }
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
                    self.handle_live_closing_response(&symbol, resp, kind, reason)
                        .await
                }
                Err(err) => {
                    if !err.execution_status_unknown() {
                        self.rt.pending_close = None;
                    }
                    let _ = self.state.pause_trading().await;
                    self.persist_runtime_state().await;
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
    pub(super) async fn finalize_close(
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

    pub(super) async fn handle_live_closing_response(
        &mut self,
        symbol: &str,
        resp: BinanceOrderResponse,
        kind: TrendEventKind,
        reason: &str,
    ) -> bool {
        let dir = match self.rt.position_state {
            TrendPositionState::Short => GridDirection::Short,
            TrendPositionState::Long | TrendPositionState::Flat => GridDirection::Long,
        };
        let side = closing_side_for_state(self.rt.position_state);
        let exec_px = execution_price(&resp, self.rt.entry_price.unwrap_or(Decimal::ZERO));
        let qty = resp.executed_qty;
        let stop_execution = kind.is_stop_loss()
            || self
                .rt
                .pending_close
                .as_ref()
                .is_some_and(|(_, original)| original.is_stop_loss());
        let matches_intent = self
            .rt
            .pending_close
            .as_ref()
            .is_none_or(|(cid, _)| cid == &resp.client_order_id);
        if !matches_intent || !resp.confirms_close(symbol, dir.leg_str(), side.as_str()) {
            if matches_intent
                && resp.is_unfilled_terminal()
                && qty.is_zero()
                && resp.symbol == symbol
                && resp.position_side.as_deref() == Some(dir.leg_str())
                && resp.side == side.as_str()
            {
                self.rt.pending_close = None;
            }
            let _ = self.state.pause_trading().await;
            self.state
                .add_log(
                    "ERROR",
                    format!(
                        "CTA 平仓订单 {} 成交或仓位归零尚未核实，保留持仓记录并暂停",
                        resp.order_id
                    ),
                )
                .await;
            self.persist_runtime_state().await;
            return false;
        }
        let Ok(remaining) = self.fresh_close_quantity(symbol, dir).await else {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", "CTA 平仓后无法核实余仓，等待对账")
                .await;
            self.persist_runtime_state().await;
            return false;
        };
        let flat = remaining.is_zero();
        let entry_px = self.rt.entry_price.unwrap_or(exec_px);
        let raw_pnl = match self.rt.position_state {
            TrendPositionState::Long => (exec_px - entry_px).saturating_mul(qty),
            TrendPositionState::Short => (entry_px - exec_px).saturating_mul(qty),
            TrendPositionState::Flat => Decimal::ZERO,
        };
        let fee = exec_px.saturating_mul(qty).saturating_mul(dec!(0.0005));
        let net_pnl = self.rt.partial_close_net + raw_pnl - self.rt.entry_fees - fee;
        if !self
            .record_live_trade_from_response(
                symbol,
                dir,
                side,
                &resp,
                exec_px,
                reason,
                flat.then_some(net_pnl),
            )
            .await
        {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", "CTA 平仓成交写入失败，等待重试")
                .await;
            return false;
        }
        if !flat {
            self.rt.partial_close_net += raw_pnl - fee;
            self.rt.position_qty = remaining;
            self.rt.total_cost_notional = entry_px * self.rt.position_qty;
            self.rt.pending_close = None;
            if stop_execution {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
            }
            let _ = self.state.pause_trading().await;
            self.state
                .add_log(
                    "ERROR",
                    format!("CTA 平仓后仍有余仓 {remaining}，策略已暂停"),
                )
                .await;
            self.persist_runtime_state().await;
            return false;
        }
        if !stop_execution && self.cancel_live_stop_loss(symbol).await.is_err() {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", "CTA 仓位已归零，剩余止损单待核对")
                .await;
            return false;
        }
        self.finalize_close(symbol, dir, kind, exec_px, qty, net_pnl, reason)
            .await;
        self.save_runtime_state().await.is_ok()
    }

    async fn fresh_close_quantity(
        &self,
        symbol: &str,
        direction: GridDirection,
    ) -> anyhow::Result<Decimal> {
        let scope = self.state.config.read().await.leg_scope();
        let (position, _) = self
            .core
            .sync_leg_position(&self.client, symbol, scope, false)
            .await
            .map_err(|err| anyhow::anyhow!("CTA 持仓查询失败：{err:?}"))?;
        let size = position.size.abs();
        anyhow::ensure!(
            size.is_zero() || position.position_side.as_deref() == Some(direction.leg_str()),
            "交易所持仓方向与 CTA 平仓腿不一致"
        );
        *self.state.position.write().await = position;
        Ok(size)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn record_live_trade_from_response(
        &mut self,
        symbol: &str,
        direction: GridDirection,
        side: crate::types::OrderSide,
        resp: &BinanceOrderResponse,
        price: Decimal,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) -> bool {
        let qty = resp.executed_qty;
        if qty <= Decimal::ZERO {
            return false;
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
        self.state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, None)
            .await
    }

    pub(super) async fn reconcile_pending_close(&mut self, symbol: &str) -> anyhow::Result<bool> {
        let Some((cid, kind)) = self.rt.pending_close.clone() else {
            return Ok(false);
        };
        let order = self
            .client
            .lookup_order_by_client_id(symbol, &cid)
            .await?
            .ok_or_else(|| anyhow::anyhow!("待核对 CTA 平仓单 {cid} 尚未查到"))?;
        Ok(self
            .handle_live_closing_response(symbol, order, kind, kind.label_zh())
            .await)
    }

    pub(super) async fn reconcile_triggered_stop(
        &mut self,
        symbol: &str,
        flat: bool,
    ) -> anyhow::Result<bool> {
        let id = self.rt.active_stop_algo_id;
        let cid = self.rt.active_stop_client_algo_id.as_deref();
        if id.is_none() && cid.is_none() {
            return Ok(false);
        }
        let Some(algo) = self.client.get_algo_order(symbol, id, cid).await? else {
            return Ok(false);
        };
        anyhow::ensure!(
            id.is_none_or(|id| id == algo.algo_id)
                && cid.is_none_or(|cid| cid == algo.client_algo_id),
            "CTA 止损单号不一致"
        );
        if algo.is_open() {
            if flat {
                self.cancel_live_stop_loss(symbol).await?;
            }
            return Ok(!flat);
        }
        anyhow::ensure!(algo.is_terminal(), "CTA 止损单尚未确认终态");
        if !algo.is_triggered() {
            return Ok(false);
        }
        let order = self
            .core
            .triggered_stop_fill(
                &self.client,
                symbol,
                &algo,
                leg_str_for_state(self.rt.position_state),
                closing_side_for_state(self.rt.position_state).as_str(),
            )
            .await?;
        anyhow::ensure!(
            self.handle_live_closing_response(
                symbol,
                order,
                TrendEventKind::StopLoss,
                "交易所硬止损"
            )
            .await,
            "CTA 止损尚未结清"
        );
        Ok(true)
    }
}
