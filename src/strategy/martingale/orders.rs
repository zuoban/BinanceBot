use super::ladder::compute_stop_loss_price;
use super::MartingaleTradingEngine;
use crate::config::{MartingaleConfig, PositionLegScope, StrategyType};
use crate::exchange::client::NewStopMarketRequest;
use crate::exchange::model::{BinanceAlgoOrderResponse, BinanceOrderResponse};
use crate::strategy::core::paper_broker::update_paper_account;
use crate::strategy::core::{PaperStopOrder, StopMarketOutcome};
use crate::strategy::precision::SymbolRules;
use crate::types::{
    apply_fill_to_position, AccountInfo, GridOrder, OrderPurpose, OrderSide, OrderStatus,
    PositionInfo, StrategyRuntimeSnapshot, TradeRecord, TradingMode,
};
use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, warn};
use uuid::Uuid;

pub(super) fn short_uid() -> String {
    let mut buf = [0u8; 32];
    let s = Uuid::new_v4().simple().encode_lower(&mut buf);
    s[..16].to_string()
}

pub(super) fn base_client_id() -> String {
    format!("mb_{}", short_uid())
}

pub(super) fn safety_client_id(index: usize) -> String {
    format!("ms_{index}_{}", short_uid())
}

pub(super) fn tp_client_id() -> String {
    format!("mtp_{}", short_uid())
}

pub(super) fn sl_client_algo_id() -> String {
    format!("msl_{}", short_uid())
}

pub(super) fn close_client_id() -> String {
    format!("mc_{}", short_uid())
}

pub(super) fn fallback_market_client_id() -> String {
    format!("mfb_{}", short_uid())
}

#[allow(dead_code)]
pub(super) fn is_martingale_client_id(cid: &str) -> bool {
    cid.starts_with("mb_")
        || cid.starts_with("ms_")
        || cid.starts_with("mtp_")
        || cid.starts_with("msl_")
        || cid.starts_with("mc_")
        || cid.starts_with("mfb_")
}

pub(super) fn is_safety_client_id(cid: &str) -> bool {
    cid.starts_with("ms_")
}

pub(super) fn order_role_from_cid(cid: &str) -> String {
    if cid.starts_with("mb_") {
        return "首单".to_string();
    }
    if let Some(rest) = cid.strip_prefix("ms_") {
        if let Some((idx, _)) = rest.split_once('_') {
            return format!("安全单 #{idx}");
        }
        return "安全单".to_string();
    }
    if cid.starts_with("mtp_") {
        return "固定止盈".to_string();
    }
    if cid.starts_with("msl_") || cid.starts_with("mfb_") {
        return "硬止损".to_string();
    }
    if cid.starts_with("mc_") {
        return "市价平仓".to_string();
    }
    "马丁成交".to_string()
}

pub(super) fn execution_price(order: &BinanceOrderResponse, fallback: Decimal) -> Decimal {
    order
        .avg_price
        .filter(|p| *p > Decimal::ZERO)
        .unwrap_or_else(|| {
            if order.price > Decimal::ZERO {
                order.price
            } else {
                fallback
            }
        })
}

pub(super) fn calculate_market_quantity(
    rules: &SymbolRules,
    price: Decimal,
    amount_usdc: Decimal,
) -> Option<Decimal> {
    if price <= Decimal::ZERO || amount_usdc <= Decimal::ZERO {
        return None;
    }
    let raw_qty = amount_usdc.checked_div(price)?;
    let qty = rules.round_market_quantity(raw_qty);
    let min_qty = rules.market_min_qty.max(rules.min_qty);
    let max_qty = rules.market_max_qty.min(rules.max_qty);
    let notional = qty.checked_mul(price)?;
    (qty >= min_qty && qty <= max_qty && notional >= rules.min_notional).then_some(qty)
}

impl MartingaleTradingEngine {
    pub(super) async fn sync_runtime_snapshot(&self) {
        let rules = self.state.rules.read().await.clone();
        let summary = self.rt.to_runtime_summary(&rules);
        *self.state.strategy_runtime.write().await =
            Some(StrategyRuntimeSnapshot::Martingale(summary));
    }

    pub(super) async fn persist_runtime_state(&self) {
        self.sync_runtime_snapshot().await;
        let (strategy_id, mode) = {
            let cfg = self.state.config.read().await;
            (cfg.resolved_strategy_id(), cfg.exchange.trading_mode())
        };
        match serde_json::to_string(&self.rt) {
            Ok(json) => {
                if let Err(err) = self
                    .state
                    .db
                    .run_blocking(move |db| {
                        db.save_strategy_runtime_state(
                            &strategy_id,
                            mode,
                            StrategyType::Martingale,
                            &json,
                        )
                    })
                    .await
                {
                    error!(%err, "持久化马丁格尔运行时状态失败");
                }
            }
            Err(err) => error!(%err, "序列化马丁格尔运行时状态失败"),
        }
    }

    pub(super) async fn load_runtime_state_from_db(
        &mut self,
        default_cfg: &MartingaleConfig,
    ) -> Result<()> {
        let (strategy_id, mode) = {
            let cfg = self.state.config.read().await;
            (cfg.resolved_strategy_id(), cfg.exchange.trading_mode())
        };
        let loaded = self
            .state
            .db
            .run_blocking(move |db| db.load_strategy_runtime_state(&strategy_id, mode))
            .await?;
        if let Some((StrategyType::Martingale, json)) = loaded {
            let mut state: super::state::MartingalePersistedState = serde_json::from_str(&json)?;
            let outcome = state.apply_hot_config(default_cfg.clone());
            if outcome.next_round_queued {
                self.state
                    .add_log(
                        "INFO",
                        "已保留下一轮待生效配置，当前轮次继续使用原有安全单阶梯",
                    )
                    .await;
            }
            self.rt = state;
        } else {
            self.rt = super::state::MartingalePersistedState::new(default_cfg.clone());
        }
        self.sync_runtime_snapshot().await;
        Ok(())
    }

    pub(super) fn refresh_paper_stop_order(&mut self, symbol: &str, rules: &SymbolRules) {
        self.paper_stop_order = None;
        let cfg = &self.rt.active_round_config;
        let Some(base_price) = self.rt.base_entry_price else {
            return;
        };
        let Some(sl_price) = compute_stop_loss_price(base_price, cfg, rules) else {
            return;
        };
        if !matches!(
            self.rt.phase,
            crate::types::MartingalePhase::ActiveRound
                | crate::types::MartingalePhase::TrailingTakeProfit
        ) {
            return;
        }
        let cid = self
            .rt
            .active_stop_client_algo_id
            .get_or_insert_with(sl_client_algo_id)
            .clone();
        self.paper_stop_order = Some(PaperStopOrder {
            client_algo_id: cid,
            symbol: symbol.to_string(),
            close_side: cfg.direction.closing_side(),
            position_side: cfg.direction.leg_str().to_string(),
            trigger_price: sl_price,
            quantity: None,
        });
    }

    pub(super) async fn sync_live_stop_loss(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        mark_price: Decimal,
    ) -> Result<Option<BinanceOrderResponse>> {
        let cfg = &self.rt.active_round_config;
        let leg = cfg.direction.leg_str().to_string();
        let close_side = cfg.direction.closing_side().as_str();
        let old_algo_id = self.rt.active_stop_algo_id;
        let old_cid = self.rt.active_stop_client_algo_id.clone();

        let Some(base_price) = self.rt.base_entry_price else {
            return Ok(None);
        };
        let Some(sl_price) = compute_stop_loss_price(base_price, cfg, rules) else {
            // Stop loss disabled: cancel any existing exchange algo stop.
            if old_algo_id.is_some() || old_cid.is_some() {
                let _ = self
                    .client
                    .cancel_algo_order(symbol, old_algo_id, old_cid.as_deref())
                    .await;
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
            }
            return Ok(None);
        };

        let trigger_str = rules.format_price(sl_price);
        let new_cid = sl_client_algo_id();
        let fallback_cid = fallback_market_client_id();
        let fallback_qty_str = rules.format_market_quantity(self.rt.position_qty);

        let outcome = if old_algo_id.is_some() || old_cid.is_some() {
            self.core
                .replace_stop_market_with_fallback(
                    &self.client,
                    old_algo_id,
                    old_cid.as_deref(),
                    NewStopMarketRequest {
                        symbol,
                        side: close_side,
                        position_side: &leg,
                        trigger_price: &trigger_str,
                        quantity: None,
                        close_position: true,
                        client_algo_id: &new_cid,
                        working_type: "MARK_PRICE",
                    },
                    sl_price,
                    mark_price,
                    &fallback_qty_str,
                    &fallback_cid,
                )
                .await
        } else {
            self.core
                .place_stop_market_with_fallback(
                    &self.client,
                    NewStopMarketRequest {
                        symbol,
                        side: close_side,
                        position_side: &leg,
                        trigger_price: &trigger_str,
                        quantity: None,
                        close_position: true,
                        client_algo_id: &new_cid,
                        working_type: "MARK_PRICE",
                    },
                    sl_price,
                    mark_price,
                    &fallback_qty_str,
                    &fallback_cid,
                )
                .await
        };

        match outcome {
            StopMarketOutcome::Placed(algo) => {
                self.rt.active_stop_algo_id = Some(algo.algo_id);
                self.rt.active_stop_client_algo_id = Some(algo.client_algo_id);
                Ok(None)
            }
            StopMarketOutcome::ImmediateMarketClosed(order) => {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
                Ok(Some(order))
            }
            StopMarketOutcome::AlreadyTriggered(algo) => {
                self.rt.active_stop_algo_id = Some(algo.algo_id);
                Ok(None)
            }
            StopMarketOutcome::Failed(err) => Err(anyhow::anyhow!("{err}")),
        }
    }

    pub(super) async fn ensure_live_algo_sl_present(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        mark_price: Decimal,
        open_algos: &[BinanceAlgoOrderResponse],
    ) -> Result<Option<BinanceOrderResponse>> {
        let Some(base_price) = self.rt.base_entry_price else {
            return Ok(None);
        };
        let Some(sl_price) =
            compute_stop_loss_price(base_price, &self.rt.active_round_config, rules)
        else {
            return Ok(None);
        };
        let existing = open_algos.iter().find(|a| {
            a.is_open()
                && ((self.rt.active_stop_algo_id == Some(a.algo_id))
                    || self
                        .rt
                        .active_stop_client_algo_id
                        .as_deref()
                        .is_some_and(|cid| cid == a.client_algo_id))
        });
        if let Some(found) = existing {
            if (found.trigger_price - sl_price).abs() <= rules.tick_size {
                self.rt.active_stop_algo_id = Some(found.algo_id);
                self.rt.active_stop_client_algo_id = Some(found.client_algo_id.clone());
                return Ok(None);
            }
        }
        self.sync_live_stop_loss(symbol, rules, mark_price).await
    }

    pub(super) async fn cancel_open_orders_matching(
        &mut self,
        symbol: &str,
        is_paper: bool,
        cancel_stop_algo: bool,
        predicate: impl Fn(&str) -> bool,
    ) -> bool {
        let mut all_ok = true;
        if is_paper {
            let mut active = self.state.active_orders.write().await;
            active.retain(|cid, _| !predicate(cid));
            if cancel_stop_algo {
                self.paper_stop_order = None;
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
            }
        } else {
            let open_ids: Vec<GridOrder> = {
                let active = self.state.active_orders.read().await;
                active
                    .values()
                    .filter(|o| predicate(&o.client_order_id))
                    .cloned()
                    .collect()
            };
            let mut failed_cids = std::collections::HashSet::new();
            for order in open_ids {
                let res = match order.order_id {
                    Some(oid) => self.client.cancel_order(symbol, Some(oid), None).await,
                    None => {
                        self.client
                            .cancel_order(symbol, None, Some(&order.client_order_id))
                            .await
                    }
                };
                match res {
                    Ok(_) => {
                        let cid = order.client_order_id.clone();
                        let _ = self
                            .state
                            .db
                            .run_blocking(move |db| db.delete_managed_order(&cid))
                            .await;
                        self.state
                            .active_orders
                            .write()
                            .await
                            .remove(&order.client_order_id);
                    }
                    Err(err) => {
                        warn!(cid = %order.client_order_id, %err, "撤除马丁挂单失败");
                        failed_cids.insert(order.client_order_id);
                        all_ok = false;
                    }
                }
            }
            if cancel_stop_algo
                && (self.rt.active_stop_algo_id.is_some()
                    || self.rt.active_stop_client_algo_id.is_some())
            {
                match self
                    .client
                    .cancel_algo_order(
                        symbol,
                        self.rt.active_stop_algo_id,
                        self.rt.active_stop_client_algo_id.as_deref(),
                    )
                    .await
                {
                    Ok(_) => {
                        self.rt.active_stop_algo_id = None;
                        self.rt.active_stop_client_algo_id = None;
                    }
                    Err(err) => {
                        // Verify whether already gone/terminal before marking failure.
                        if let Ok(Some(found)) = self
                            .client
                            .get_algo_order(
                                symbol,
                                self.rt.active_stop_algo_id,
                                self.rt.active_stop_client_algo_id.as_deref(),
                            )
                            .await
                        {
                            if found.is_open() {
                                warn!(%err, "撤除硬止损条件单失败且仍活跃");
                                all_ok = false;
                            } else {
                                self.rt.active_stop_algo_id = None;
                                self.rt.active_stop_client_algo_id = None;
                            }
                        } else {
                            self.rt.active_stop_algo_id = None;
                            self.rt.active_stop_client_algo_id = None;
                        }
                    }
                }
            }

            // Only prune tracking maps for orders whose cancellation did NOT fail.
            self.rt
                .active_safety_client_order_ids
                .retain(|_, cid| !predicate(cid) || failed_cids.contains(cid));
            if self
                .rt
                .active_tp_client_order_id
                .as_deref()
                .is_some_and(|cid| predicate(cid) && !failed_cids.contains(cid))
            {
                self.rt.active_tp_client_order_id = None;
            }
            if self
                .rt
                .active_base_client_order_id
                .as_deref()
                .is_some_and(|cid| predicate(cid) && !failed_cids.contains(cid))
            {
                self.rt.active_base_client_order_id = None;
            }
            return all_ok;
        }

        // Paper mode: prune tracking maps for canceled orders.
        self.rt
            .active_safety_client_order_ids
            .retain(|_, cid| !predicate(cid));
        if self
            .rt
            .active_tp_client_order_id
            .as_deref()
            .is_some_and(&predicate)
        {
            self.rt.active_tp_client_order_id = None;
        }
        if self
            .rt
            .active_base_client_order_id
            .as_deref()
            .is_some_and(&predicate)
        {
            self.rt.active_base_client_order_id = None;
        }
        all_ok
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn simulate_paper_fill_and_record(
        &self,
        symbol: &str,
        side: OrderSide,
        price: Decimal,
        qty: Decimal,
        client_order_id: &str,
        is_maker: bool,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) -> Option<(Decimal, Decimal)> {
        let direction = self.rt.active_round_config.direction;
        let fee_rate = if is_maker { dec!(0.0002) } else { dec!(0.0005) };
        let notional = price.saturating_mul(qty);
        let commission = notional.saturating_mul(fee_rate);

        let mut pos = self.state.position.read().await.clone();
        let (new_size, new_entry, realized_pnl) =
            apply_fill_to_position(pos.size, pos.entry_price, side, price, qty);
        pos.size = new_size;
        pos.entry_price = new_entry;
        let ticker = self.state.ticker.read().await.clone();
        let mut acc = self.state.account.read().await.clone();
        acc.total_wallet_balance = acc
            .total_wallet_balance
            .saturating_add(realized_pnl)
            .saturating_sub(commission);
        update_paper_account(&mut pos, &mut acc, &ticker);

        let trade = TradeRecord {
            strategy_id: Some(self.state.strategy_id().to_string()),
            strategy_type: Some(StrategyType::Martingale),
            position_side: Some(direction.leg_str().to_string()),
            trade_id: format!("paper_{}", Uuid::new_v4().simple()),
            symbol: symbol.to_string(),
            mode: TradingMode::Paper,
            side,
            price,
            quantity: qty,
            amount_usdc: notional,
            realized_pnl,
            commission,
            commission_asset: crate::types::quote_asset(symbol).map(str::to_string),
            pnl_verified: true,
            is_maker,
            timestamp: Utc::now(),
            note: role.to_string(),
            client_order_id: client_order_id.to_string(),
        };

        let ok = self
            .state
            .record_trade_with_paper_state(trade, cycle_profit, None, None, Some((pos, acc)))
            .await;
        if !ok {
            return None;
        }
        Some((realized_pnl, commission))
    }

    pub(super) async fn sync_rules_and_leg_position(
        &mut self,
        symbol: &str,
        leg_scope: PositionLegScope,
        shared: bool,
    ) -> Result<(SymbolRules, PositionInfo, AccountInfo)> {
        let rules = if self.rules_loaded_symbol.as_deref() == Some(symbol) && shared {
            self.state.rules.read().await.clone()
        } else {
            let info = self.client.get_exchange_info(Some(symbol)).await?;
            let parsed = SymbolRules::from_trading_exchange_info(&info, symbol)
                .map_err(|err| err.into_chinese_error(symbol))?;
            *self.state.rules.write().await = parsed.clone();
            self.rules_loaded_symbol = Some(symbol.to_string());
            parsed
        };
        let (pos, _) = self
            .core
            .sync_leg_position(&self.client, symbol, leg_scope, shared)
            .await
            .map_err(|err| anyhow::anyhow!("同步持仓失败: {err:?}"))?;
        *self.state.position.write().await = pos.clone();

        let acc_snap = if shared {
            self.account_cache.get(&self.client).await?
        } else {
            self.account_cache.refresh_critical(&self.client).await?
        };
        let quote = crate::types::quote_asset(symbol).unwrap_or("USDC");
        let asset = acc_snap
            .account
            .margin_asset_for_symbol(symbol)
            .or_else(|| acc_snap.account.assets.first());
        let acc = AccountInfo {
            asset: asset.map_or_else(|| quote.to_string(), |a| a.asset.clone()),
            total_wallet_balance: asset.map_or(Decimal::ZERO, |a| a.wallet_balance),
            available_balance: asset.map_or(Decimal::ZERO, |a| a.available_balance),
            margin_balance: asset.map_or(Decimal::ZERO, |a| a.margin_balance),
            unrealized_profit: asset.map_or(Decimal::ZERO, |a| a.unrealized_profit),
            update_time: acc_snap.received_at,
        };
        *self.state.account.write().await = acc.clone();
        Ok((rules, pos, acc))
    }
}

pub(super) fn order_side_from_str(side: &str) -> OrderSide {
    OrderSide::from_exchange_str(side).unwrap_or(OrderSide::Buy)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn grid_direction_for_limit_order(
    symbol: &str,
    cid: &str,
    side: OrderSide,
    price: Decimal,
    qty: Decimal,
    order_id: Option<i64>,
    purpose: OrderPurpose,
    _note: String,
) -> GridOrder {
    GridOrder {
        client_order_id: cid.to_string(),
        order_id,
        symbol: symbol.to_string(),
        side,
        price,
        quantity: qty,
        amount_usdc: price.saturating_mul(qty),
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        grid_level: 0,
        paired_client_order_id: None,
        is_take_profit: purpose == OrderPurpose::TakeProfit,
        purpose,
        merge_sources: Vec::new(),
    }
}
