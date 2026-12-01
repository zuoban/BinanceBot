use super::ladder;
use super::orders::*;
use super::MartingaleTradingEngine;
use crate::strategy::core::PaperBroker;
use crate::strategy::precision::SymbolRules;
use crate::telegram::MartingaleRoundOutcome;
use crate::types::{BotStatus, GridOrder, MartingalePhase, OrderPurpose};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;

impl MartingaleTradingEngine {
    pub(super) async fn rehydrate_paper_orders(&mut self, symbol: &str, rules: &SymbolRules) {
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

    pub(super) async fn step_paper_on_mark_price(&mut self, symbol: &str, mark_price: Decimal) {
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

    pub(super) async fn on_paper_limit_filled(&mut self, symbol: &str, filled: GridOrder) {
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
}
