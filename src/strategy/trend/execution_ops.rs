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
use tracing::{error, warn};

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
    pub(super) async fn record_live_trade_from_response(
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
    pub(super) async fn record_live_algo_stop_trade(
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
}
