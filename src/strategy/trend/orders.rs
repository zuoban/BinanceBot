use super::TrendTradingEngine;
use crate::config::{PositionLegScope, StrategyType, TrendConfig};
use crate::exchange::client::NewStopMarketRequest;
use crate::exchange::BinanceOrderResponse;
use crate::strategy::core::paper_broker::update_paper_account;
use crate::strategy::core::{PaperStopOrder, StopMarketOutcome};
use crate::strategy::precision::SymbolRules;
use crate::types::{
    apply_fill_to_position, AccountInfo, OrderSide, PositionInfo, StrategyRuntimeSnapshot,
    TradeRecord, TradingMode, TrendPositionState,
};
use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, warn};
use uuid::Uuid;

fn short_uid() -> String {
    let mut buf = [0u8; 32];
    let s = Uuid::new_v4().simple().encode_lower(&mut buf);
    s[..10].to_string()
}

pub(super) fn entry_client_id() -> String {
    format!("te_{}", short_uid())
}

pub(super) fn exit_client_id() -> String {
    format!("tx_{}", short_uid())
}

pub(super) fn sl_client_algo_id() -> String {
    format!("tsl_{}", short_uid())
}

pub(super) fn fallback_market_client_id() -> String {
    format!("tfb_{}", short_uid())
}

pub(super) fn leg_str_for_state(side: TrendPositionState) -> &'static str {
    match side {
        TrendPositionState::Short => "SHORT",
        TrendPositionState::Long | TrendPositionState::Flat => "LONG",
    }
}

pub(super) fn opening_side_for_dir(dir: crate::types::GridDirection) -> OrderSide {
    match dir {
        crate::types::GridDirection::Long => OrderSide::Buy,
        crate::types::GridDirection::Short => OrderSide::Sell,
    }
}

pub(super) use crate::strategy::core::execution_price;

pub(super) fn closing_side_for_state(side: TrendPositionState) -> OrderSide {
    match side {
        TrendPositionState::Short => OrderSide::Buy,
        TrendPositionState::Long | TrendPositionState::Flat => OrderSide::Sell,
    }
}

impl TrendTradingEngine {
    pub(super) async fn save_runtime_state(&self) -> Result<()> {
        anyhow::ensure!(self.runtime_loaded, "CTA 运行状态尚未读取，保留原快照");
        let mode = self.state.config.read().await.exchange.trading_mode();
        let sid = self.state.strategy_id().to_string();
        let saved = async {
            let json = serde_json::to_string(&self.rt)?;
            self.state
                .db
                .run_blocking(move |db| {
                    db.save_strategy_runtime_state(&sid, mode, StrategyType::Trend, &json)
                })
                .await
        }
        .await;
        if let Err(err) = &saved {
            let detail = format!(
                "CTA 运行状态保存失败，策略已暂停（策略 {}，止损单 {:?}）：{err}",
                self.state.strategy_id(),
                self.rt.active_stop_algo_id
            );
            error!("{detail}");
            let _ = self.state.pause_trading().await;
            self.state.add_log("ERROR", detail).await;
        } else {
            *self.state.strategy_runtime.write().await =
                Some(StrategyRuntimeSnapshot::Trend(self.rt.to_runtime_summary()));
        }
        saved
    }

    pub(super) async fn persist_runtime_state(&self) {
        let _ = self.save_runtime_state().await;
    }

    pub(super) async fn load_runtime_state_from_db(&mut self, cfg: &TrendConfig) -> Result<()> {
        self.runtime_loaded = false;
        let mode = self.state.config.read().await.exchange.trading_mode();
        let sid = self.state.strategy_id().to_string();
        let loaded = self
            .state
            .db
            .run_blocking(move |db| db.load_strategy_runtime_state(&sid, mode))
            .await?;
        if let Some((StrategyType::Trend, json)) = loaded {
            let mut parsed = serde_json::from_str::<super::state::TrendPersistedState>(&json)?;
            parsed.active_config = cfg.clone();
            self.rt = parsed;
        }
        let summary = self.rt.to_runtime_summary();
        self.runtime_loaded = true;
        *self.state.strategy_runtime.write().await = Some(StrategyRuntimeSnapshot::Trend(summary));
        Ok(())
    }

    pub(super) fn refresh_paper_stop_order(&mut self, symbol: &str) {
        let Some(sl_price) = self.rt.effective_stop_price() else {
            self.paper_stop_order = None;
            return;
        };
        if self.rt.position_state == TrendPositionState::Flat
            || self.rt.position_qty <= Decimal::ZERO
        {
            self.paper_stop_order = None;
            return;
        }
        self.paper_stop_order = Some(PaperStopOrder {
            client_algo_id: sl_client_algo_id(),
            symbol: symbol.to_string(),
            close_side: closing_side_for_state(self.rt.position_state),
            position_side: leg_str_for_state(self.rt.position_state).to_string(),
            trigger_price: sl_price,
            quantity: Some(self.rt.position_qty),
        });
    }

    pub(super) async fn cancel_live_stop_loss(&mut self, symbol: &str) -> Result<()> {
        if self.rt.active_stop_algo_id.is_none() && self.rt.active_stop_client_algo_id.is_none() {
            return Ok(());
        }
        let canceled = self
            .client
            .cancel_algo_order(
                symbol,
                self.rt.active_stop_algo_id,
                self.rt.active_stop_client_algo_id.as_deref(),
            )
            .await;
        if !canceled.is_ok_and(|algo| algo.is_terminal() && !algo.is_triggered()) {
            let existing = self
                .client
                .get_algo_order(
                    symbol,
                    self.rt.active_stop_algo_id,
                    self.rt.active_stop_client_algo_id.as_deref(),
                )
                .await?;
            anyhow::ensure!(
                !existing.is_some_and(|algo| !algo.is_terminal() || algo.is_triggered()),
                "CTA 止损撤单待核对"
            );
        }
        self.rt.active_stop_algo_id = None;
        self.rt.active_stop_client_algo_id = None;
        Ok(())
    }

    pub(super) async fn sync_live_stop_loss(
        &mut self,
        symbol: &str,
        rules: &SymbolRules,
        mark_price: Decimal,
    ) -> Result<Option<BinanceOrderResponse>> {
        if self.rt.position_state == TrendPositionState::Flat
            || self.rt.position_qty <= Decimal::ZERO
        {
            self.cancel_live_stop_loss(symbol).await?;
            return Ok(None);
        }
        let Some(sl_price) = self.rt.effective_stop_price() else {
            self.cancel_live_stop_loss(symbol).await?;
            return Ok(None);
        };

        let leg = leg_str_for_state(self.rt.position_state);
        let close_side = closing_side_for_state(self.rt.position_state).as_str();
        let trigger_str = rules.format_price(sl_price);
        let new_cid = sl_client_algo_id();
        let fallback_cid = fallback_market_client_id();
        let fallback_qty_str = rules.format_market_quantity(self.rt.position_qty);
        let old_algo_id = self.rt.active_stop_algo_id;
        let old_cid = self.rt.active_stop_client_algo_id.clone();

        let outcome = if old_algo_id.is_some() || old_cid.is_some() {
            self.core
                .replace_stop_market_with_fallback(
                    &self.client,
                    old_algo_id,
                    old_cid.as_deref(),
                    NewStopMarketRequest {
                        symbol,
                        side: close_side,
                        position_side: leg,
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
                        position_side: leg,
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
            StopMarketOutcome::ImmediateMarketClosed(resp) => {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
                self.rt.pending_close =
                    Some((fallback_cid, crate::telegram::TrendEventKind::StopLoss));
                self.save_runtime_state().await?;
                Ok(Some(resp))
            }
            StopMarketOutcome::AlreadyTriggered(algo) => {
                let result = self
                    .core
                    .triggered_stop_fill(&self.client, symbol, &algo, leg, close_side)
                    .await;
                if let Err(err) = &result {
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log("ERROR", format!("CTA 止损已触发，等待核实子订单：{err}"))
                        .await;
                }
                let order = result?;
                self.rt.pending_close = Some((
                    order.client_order_id.clone(),
                    crate::telegram::TrendEventKind::StopLoss,
                ));
                self.save_runtime_state().await?;
                Ok(Some(order))
            }
            StopMarketOutcome::FallbackUnconfirmed(err) => {
                self.rt.active_stop_algo_id = None;
                self.rt.active_stop_client_algo_id = None;
                self.rt.pending_close =
                    Some((fallback_cid, crate::telegram::TrendEventKind::StopLoss));
                self.save_runtime_state().await?;
                anyhow::bail!("{err}");
            }
            StopMarketOutcome::Failed(err) => {
                error!(%symbol, %err, "CTA 条件止损单下单失败，自动暂停策略");
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log(
                        "ERROR",
                        format!("CTA STOP_MARKET 止损单失败，已安全暂停：{err}"),
                    )
                    .await;
                Err(anyhow::anyhow!(err))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn simulate_paper_market_fill_and_record(
        &self,
        symbol: &str,
        side: OrderSide,
        leg: &str,
        price: Decimal,
        qty: Decimal,
        client_order_id: &str,
        role: &str,
        cycle_profit: Option<Decimal>,
    ) -> Option<(Decimal, Decimal)> {
        let fee_rate = dec!(0.0005);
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
            strategy_type: Some(StrategyType::Trend),
            position_side: Some(leg.to_string()),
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
            is_maker: false,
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

    pub(super) async fn sync_rules_and_position(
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

pub(super) fn warn_slippage_if_none(symbol: &str, err: &anyhow::Error) {
    warn!(%symbol, %err, "CTA 操作告警");
}
