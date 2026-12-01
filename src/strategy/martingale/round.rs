use super::ladder;
use super::orders::*;
use super::MartingaleTradingEngine;
use crate::config::MartingaleBaseOrderType;
use crate::exchange::client::{NewMarketOrderRequest, NewOrderRequest};
use crate::exchange::BinanceOrderResponse;
use crate::strategy::core::{PaperBroker, RiskGuardEvaluator};
use crate::strategy::precision::SymbolRules;
use crate::telegram::{MartingaleRoundNotification, MartingaleRoundOutcome};
use crate::types::{BotStatus, MartingalePhase, OrderPurpose};
use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, warn};

impl MartingaleTradingEngine {
    pub(super) async fn activate_trailing_take_profit(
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

    pub(super) async fn try_open_round(&mut self) {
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

    pub(super) async fn on_base_filled(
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

    pub(super) async fn replenish_safety_and_tp(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        is_paper: bool,
    ) {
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

    pub(super) async fn replace_take_profit_order(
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

    pub(super) async fn execute_live_trailing_close(&mut self, symbol: &str) {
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

    pub(super) async fn close_live_leg_market(
        &mut self,
        symbol: &str,
        outcome: MartingaleRoundOutcome,
        role: &str,
    ) -> Result<()> {
        let direction = self.rt.active_round_config.direction;
        let close_side = direction.closing_side().as_str();
        let leg = direction.leg_str().to_string();
        let open = self.client.get_open_orders(symbol).await?;
        self.adopt_open_live_orders(&open).await;
        if self.rt.pending_close.is_some() {
            return self.reconcile_pending_close(symbol).await;
        }
        let had_round = !matches!(
            self.rt.phase,
            MartingalePhase::Idle | MartingalePhase::WaitingEntry
        ) || !self.rt.position_qty.is_zero();
        let open_algos = self.client.get_open_algo_orders(symbol).await?;
        if had_round
            && self
                .check_and_handle_offline_exit(symbol, &open_algos)
                .await?
        {
            return Ok(());
        }
        anyhow::ensure!(
            self.cancel_open_orders_matching(symbol, false, false, |_| true)
                .await,
            "平仓前普通挂单未撤清，保留硬止损"
        );
        let (rules, pos, _) = self
            .sync_rules_and_leg_position(symbol, direction.into(), false)
            .await?;
        let close_qty = rules.round_market_quantity(pos.size.abs());
        if pos.size.is_zero() {
            if had_round {
                anyhow::bail!("交易所已空仓但无可核实的平仓成交，请核对本轮成交");
            }
            anyhow::ensure!(
                self.cancel_open_orders_matching(symbol, false, true, |_| true)
                    .await,
                "仓位已归零，停止单清理待核对"
            );
            let _ = self.state.pause_trading().await;
            self.rt.reset_for_next_round();
            self.save_runtime_state().await?;
            return Ok(());
        }
        anyhow::ensure!(
            close_qty > Decimal::ZERO,
            "剩余仓位小于市价单步长，保留硬止损"
        );
        let qty_str = rules.format_market_quantity(close_qty);
        let cid = close_client_id();
        self.rt.pending_close = Some((cid.clone(), outcome));
        if let Err(err) = self.save_runtime_state().await {
            self.rt.pending_close = None;
            return Err(err);
        }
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
            .await;
        let resp = match resp {
            Ok(resp) => resp,
            Err(err) => {
                if !err.execution_status_unknown() {
                    self.rt.pending_close = None;
                    self.persist_runtime_state().await;
                }
                return Err(err.into());
            }
        };
        anyhow::ensure!(resp.client_order_id == cid, "马丁平仓订单身份不一致");
        anyhow::ensure!(
            self.handle_live_closing_order(symbol, resp, outcome, role)
                .await,
            "成交、余仓或挂单仍待核对，轮次尚未结清"
        );
        Ok(())
    }

    pub(super) async fn reconcile_pending_close(&mut self, symbol: &str) -> Result<()> {
        let Some((cid, outcome)) = self.rt.pending_close.clone() else {
            return Ok(());
        };
        let resp = self
            .client
            .lookup_order_by_client_id(symbol, &cid)
            .await?
            .ok_or_else(|| anyhow::anyhow!("待核对马丁平仓单 {cid} 尚未查到"))?;
        anyhow::ensure!(resp.client_order_id == cid, "平仓订单身份不一致");
        let role = match outcome {
            MartingaleRoundOutcome::ManualClose => "手动结清",
            MartingaleRoundOutcome::TrailingTakeProfit => "追踪止盈",
            MartingaleRoundOutcome::TakeProfit => "固定止盈",
            MartingaleRoundOutcome::StopLoss => "硬止损",
        };
        anyhow::ensure!(
            self.handle_live_closing_order(symbol, resp, outcome, role)
                .await,
            "马丁轮次尚未结清"
        );
        Ok(())
    }

    pub(super) async fn handle_live_closing_order(
        &mut self,
        symbol: &str,
        resp: BinanceOrderResponse,
        outcome: MartingaleRoundOutcome,
        role: &str,
    ) -> bool {
        let direction = self.rt.active_round_config.direction;
        let stop_execution = outcome.is_stop_loss()
            || self
                .rt
                .pending_close
                .as_ref()
                .is_some_and(|(_, orig)| orig.is_stop_loss());
        let matches_pending = self
            .rt
            .pending_close
            .as_ref()
            .is_none_or(|(cid, _)| cid == &resp.client_order_id);
        let valid_fill = resp.confirms_close(
            symbol,
            direction.leg_str(),
            direction.closing_side().as_str(),
        );
        if self.rt.pending_close.is_none() && !resp.client_order_id.is_empty() {
            self.rt.pending_close = Some((resp.client_order_id.clone(), outcome));
        }
        if !matches_pending
            || !valid_fill
            || !self
                .cancel_open_orders_matching(symbol, false, false, |cid| {
                    cid != resp.client_order_id
                })
                .await
        {
            if matches_pending
                && resp.is_unfilled_terminal()
                && resp.executed_qty.is_zero()
                && resp.symbol == symbol
                && resp.side == direction.closing_side().as_str()
                && resp.position_side.as_deref() == Some(direction.leg_str())
            {
                self.rt.pending_close = None;
                if stop_execution {
                    self.rt.active_stop_algo_id = None;
                    self.rt.active_stop_client_algo_id = None;
                }
            }
            let _ = self.state.pause_trading().await;
            self.state
                .add_log(
                    "ERROR",
                    format!(
                        "马丁平仓订单 {} 尚未确认全部结清，保留轮次和硬止损",
                        resp.order_id
                    ),
                )
                .await;
            self.persist_runtime_state().await;
            return false;
        }
        let Ok((pos, _)) = self
            .core
            .sync_leg_position(&self.client, symbol, direction.into(), false)
            .await
        else {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", "马丁平仓后无法核实余仓，保留轮次")
                .await;
            self.persist_runtime_state().await;
            return false;
        };
        let fill_price = execution_price(&resp, Decimal::ZERO);
        let fill_qty = resp.executed_qty;
        let est = self.estimate_round_net_pnl_before_close(
            fill_price,
            fill_qty,
            if outcome == MartingaleRoundOutcome::TakeProfit {
                dec!(0.0002)
            } else {
                dec!(0.0005)
            },
        );
        let flat = pos.size.is_zero();
        let remaining = pos.size.abs();
        *self.state.position.write().await = pos;
        let recorded = self
            .record_live_trade_from_response(
                &resp,
                fill_price,
                fill_qty,
                outcome == MartingaleRoundOutcome::TakeProfit,
                role,
                flat.then_some(est),
            )
            .await;
        if !recorded {
            let _ = self.state.pause_trading().await;
            self.persist_runtime_state().await;
            return false;
        }
        self.state
            .active_orders
            .write()
            .await
            .remove(&resp.client_order_id);
        if !flat {
            let avg = self.rt.avg_entry_price.unwrap_or(fill_price);
            self.rt.round_realized_pnl +=
                (fill_price - avg) * fill_qty * ladder::direction_sign(direction);
            self.rt.position_qty = remaining;
            self.rt.total_cost_notional = avg * self.rt.position_qty;
            self.rt.pending_close = None;
            if self.rt.active_tp_client_order_id.as_deref() == Some(&resp.client_order_id) {
                self.rt.active_tp_client_order_id = None;
            }
            if stop_execution {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
            }
            let _ = self.state.pause_trading().await;
            self.state
                .add_log(
                    "ERROR",
                    format!("马丁平仓后仍有余仓 {remaining}，已暂停等待核对"),
                )
                .await;
            self.persist_runtime_state().await;
            return false;
        }
        if !self
            .cancel_open_orders_matching(symbol, false, !stop_execution, |_| true)
            .await
        {
            let _ = self.state.pause_trading().await;
            self.state
                .add_log("ERROR", "马丁仓位已归零，剩余挂单待清理")
                .await;
            self.persist_runtime_state().await;
            return false;
        }
        self.settle_round(symbol, false, outcome, est).await;
        true
    }

    pub(super) async fn settle_round(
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
}
