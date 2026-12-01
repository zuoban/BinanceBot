use crate::config::PositionLegScope;
use crate::exchange::account_cache::AccountCache;
use crate::exchange::client::{
    BinanceFuturesClient, ExchangeError, NewMarketOrderRequest, NewOrderRequest,
    NewStopMarketRequest,
};
use crate::exchange::market_cache::MarketCache;
use crate::exchange::model::{BinanceAlgoOrderResponse, HEDGE_MODE_REQUIRED_ERROR};
use crate::exchange::position_cache::PositionCache;
use crate::exchange::{BinanceOrderResponse, SharedRequestPending};
use crate::server::state::{AppState, ExchangeSubmissionGuard, PendingFillReconciliation};
use crate::strategy::core::paper_broker::PaperBroker;
use crate::telegram::{DualLegAnomalyAlert, HedgeModeAlert};
use crate::types::{OrderSide, PositionInfo};
use chrono::Utc;
use rust_decimal::Decimal;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, warn};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HedgeModeCheckResult {
    Verified,
    NotHedgeMode,
    Unavailable(String),
}

#[derive(Debug, Clone)]
pub(crate) enum LegSyncFailure {
    Pending,
    HedgeModeRequired(String),
    DualLegAnomaly,
    Missing,
    Failed(String),
}

#[derive(Debug)]
pub(crate) enum StopMarketOutcome {
    Placed(BinanceAlgoOrderResponse),
    ImmediateMarketClosed(BinanceOrderResponse),
    AlreadyTriggered(BinanceAlgoOrderResponse),
    FallbackUnconfirmed(String),
    Failed(String),
}

pub(crate) struct ExecutionContext {
    pub(crate) state: Arc<AppState>,
    pub(crate) account_cache: Arc<AccountCache>,
    pub(crate) position_cache: Arc<PositionCache>,
    #[allow(dead_code)]
    pub(crate) market_cache: Arc<MarketCache>,
    hedge_mode_alerted: AtomicBool,
}

impl ExecutionContext {
    pub(crate) fn new(
        state: Arc<AppState>,
        account_cache: Arc<AccountCache>,
        position_cache: Arc<PositionCache>,
        market_cache: Arc<MarketCache>,
    ) -> Self {
        Self {
            state,
            account_cache,
            position_cache,
            market_cache,
            hedge_mode_alerted: AtomicBool::new(false),
        }
    }

    pub(crate) fn reset_hedge_alert(&self) {
        self.hedge_mode_alerted.store(false, Ordering::SeqCst);
    }

    pub(crate) async fn handle_hedge_mode_violation(&self, detail: &str) {
        self.state
            .global_position_ready
            .store(false, Ordering::SeqCst);
        if let Err(error) = self.state.pause_trading().await {
            error!(
                strategy_id = self.state.strategy_id(),
                "Could not persist paused status after hedge mode violation: {}", error
            );
        }
        let log_msg = format!(
            "交易所双向持仓模式校验未通过，实盘策略已安全暂停：{detail}。请在币安合约设置中切换为「双向持仓模式」后再手动恢复"
        );
        self.state.add_log("ERROR", &log_msg).await;
        if !self.hedge_mode_alerted.swap(true, Ordering::SeqCst) {
            let (strategy_id, symbol, strategy_type, position_side) = {
                let config = self.state.config.read().await;
                (
                    config.resolved_strategy_id(),
                    config.exchange.symbol.clone(),
                    config.strategy_type(),
                    config.leg_scope(),
                )
            };
            self.state
                .notify_hedge_mode_alert(HedgeModeAlert {
                    strategy_id,
                    symbol,
                    strategy_type,
                    position_side,
                    detail: detail.to_string(),
                    timestamp: Utc::now(),
                })
                .await;
        }
    }

    pub(crate) async fn verify_hedge_mode(
        &self,
        client: &BinanceFuturesClient,
        critical: bool,
        pause_and_alert_on_error: bool,
    ) -> HedgeModeCheckResult {
        match self
            .position_cache
            .verify_hedge_mode(client, critical)
            .await
        {
            Ok(true) => {
                self.hedge_mode_alerted.store(false, Ordering::SeqCst);
                HedgeModeCheckResult::Verified
            }
            Ok(false) => {
                self.handle_hedge_mode_violation(
                    "检测到币安账户处于单向持仓模式（dualSidePosition = false）",
                )
                .await;
                HedgeModeCheckResult::NotHedgeMode
            }
            Err(error) => {
                let detail = error.to_string();
                if pause_and_alert_on_error {
                    self.handle_hedge_mode_violation(&format!("无法确认账户持仓模式：{detail}"))
                        .await;
                }
                HedgeModeCheckResult::Unavailable(detail)
            }
        }
    }

    pub(crate) async fn sync_leg_position(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
        leg_scope: PositionLegScope,
        shared: bool,
    ) -> Result<(PositionInfo, Instant), LegSyncFailure> {
        let result = if shared {
            self.position_cache.get_symbol_legs(client, symbol).await
        } else {
            self.position_cache
                .refresh_symbol_legs_critical(client, symbol)
                .await
        };
        let (legs, received_at) = match result {
            Ok(pair) => pair,
            Err(error) if error.is::<SharedRequestPending>() => {
                return Err(LegSyncFailure::Pending);
            }
            Err(error) => {
                let msg = error.to_string();
                if msg.contains(HEDGE_MODE_REQUIRED_ERROR) {
                    self.handle_hedge_mode_violation(&msg).await;
                    return Err(LegSyncFailure::HedgeModeRequired(msg));
                }
                return Err(LegSyncFailure::Failed(msg));
            }
        };
        let synced_at = chrono::Duration::from_std(received_at.elapsed())
            .ok()
            .map(|age| Utc::now() - age);
        match leg_scope {
            PositionLegScope::Long | PositionLegScope::Short => {
                let Some(pos) = legs.for_leg(leg_scope.as_str()).cloned() else {
                    return Err(LegSyncFailure::Missing);
                };
                Ok((pos.into_position_info(synced_at), received_at))
            }
            PositionLegScope::Both => {
                if legs.has_dual_nonzero() {
                    let long_size = legs
                        .long
                        .as_ref()
                        .map_or(rust_decimal::Decimal::ZERO, |p| p.position_amt);
                    let short_size = legs
                        .short
                        .as_ref()
                        .map_or(rust_decimal::Decimal::ZERO, |p| p.position_amt);
                    self.state
                        .global_position_ready
                        .store(false, Ordering::SeqCst);
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log(
                            "ERROR",
                            format!(
                                "双向策略检测到 {} 多空双腿同时持有仓位（LONG={}, SHORT={}），已安全暂停并触发告警",
                                symbol,
                                long_size.normalize(),
                                short_size.normalize()
                            ),
                        )
                        .await;
                    let (strategy_id, strategy_type) = {
                        let config = self.state.config.read().await;
                        (config.resolved_strategy_id(), config.strategy_type())
                    };
                    self.state
                        .notify_dual_leg_anomaly(DualLegAnomalyAlert {
                            strategy_id,
                            symbol: symbol.to_string(),
                            strategy_type,
                            long_size,
                            short_size,
                            timestamp: Utc::now(),
                        })
                        .await;
                    return Err(LegSyncFailure::DualLegAnomaly);
                }
                let selected = legs
                    .long
                    .as_ref()
                    .filter(|p| !p.position_amt.is_zero())
                    .or_else(|| legs.short.as_ref().filter(|p| !p.position_amt.is_zero()))
                    .or(legs.long.as_ref())
                    .or(legs.short.as_ref())
                    .cloned();
                let Some(pos) = selected else {
                    return Err(LegSyncFailure::Missing);
                };
                Ok((pos.into_position_info(synced_at), received_at))
            }
        }
    }

    pub(crate) fn filter_open_orders_for_leg(
        orders: Vec<BinanceOrderResponse>,
        leg_scope: PositionLegScope,
    ) -> Vec<BinanceOrderResponse> {
        orders
            .into_iter()
            .filter(|order| order.matches_leg(leg_scope))
            .collect()
    }

    pub(crate) async fn submit_limit_order(
        &self,
        client: &BinanceFuturesClient,
        exchange_guard: ExchangeSubmissionGuard,
        request: NewOrderRequest<'_>,
        invalid_snapshot_price: fn(&BinanceOrderResponse) -> bool,
        unresolved_filled_quantity: fn(&BinanceOrderResponse) -> bool,
    ) -> (
        std::result::Result<BinanceOrderResponse, ExchangeError>,
        Option<PendingFillReconciliation>,
    ) {
        let expected_client_id = request.client_order_id;
        let expected_symbol = request.symbol;
        let expected_side = request.side;
        let expected_leg = request.position_side;
        let result = client.place_order(request).await;
        let mut fill_guard = if result.as_ref().is_ok_and(|response| {
            response.executed_qty > rust_decimal::Decimal::ZERO
                || unresolved_filled_quantity(response)
                || invalid_snapshot_price(response)
                || response.client_order_id != expected_client_id
                || response.symbol != expected_symbol
                || response.side != expected_side
                || !response
                    .position_side
                    .as_deref()
                    .is_some_and(|ps| ps.eq_ignore_ascii_case(expected_leg))
        }) || result
            .as_ref()
            .is_err_and(|error| error.execution_status_unknown())
        {
            Some(self.state.publish_fill_reconciliation())
        } else {
            None
        };
        exchange_guard.complete();
        if let Some(guard) = &mut fill_guard {
            guard.acquire().await;
        }
        (result, fill_guard)
    }

    pub(crate) async fn submit_market_order(
        &self,
        client: &BinanceFuturesClient,
        request: NewMarketOrderRequest<'_>,
    ) -> std::result::Result<BinanceOrderResponse, ExchangeError> {
        let guard = if request.is_closing {
            if self.state.is_shutting_down() {
                return Err(ExchangeError::Other(
                    "程序正在退出，已取消平仓提交".to_string(),
                ));
            }
            self.state.try_exchange_submission()
        } else {
            match self.state.try_exchange_submission() {
                Some(g) => Some(g),
                None => {
                    return Err(ExchangeError::Other(
                        "当前状态禁止向交易所提交新开仓订单（风控限制/撤单中/退出中）".to_string(),
                    ));
                }
            }
        };
        let symbol = request.symbol;
        let client_order_id = request.client_order_id;
        let result = client.place_market_order(request).await;
        if let Some(guard) = guard {
            guard.complete();
        }
        match result {
            Ok(resp) => Ok(resp),
            Err(err) if err.execution_status_unknown() => {
                warn!(
                    symbol,
                    client_order_id,
                    %err,
                    "Market order execution status unknown; querying order by clientOrderId"
                );
                match client
                    .lookup_order_by_client_id(symbol, client_order_id)
                    .await
                {
                    Ok(Some(found)) if found.executed_qty > Decimal::ZERO => Ok(found),
                    Ok(Some(found)) => Err(ExchangeError::Other(format!(
                        "市价单状态未知后查得订单未成交（status={}）：{err}",
                        found.status
                    ))),
                    Ok(None) => Err(err),
                    Err(lookup_err) => Err(ExchangeError::Other(format!(
                        "市价单状态未知且反查失败：{err}；反查错误：{lookup_err}"
                    ))),
                }
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn triggered_stop_fill(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
        algo: &BinanceAlgoOrderResponse,
        leg: &str,
        side: &str,
    ) -> anyhow::Result<BinanceOrderResponse> {
        anyhow::ensure!(
            algo.is_triggered()
                && algo.symbol == symbol
                && algo.side == side
                && algo.position_side.as_deref() == Some(leg),
            "止损单状态或身份不一致"
        );
        let id = algo
            .actual_order_id
            .filter(|id| *id > 0)
            .ok_or_else(|| anyhow::anyhow!("止损单 {} 尚无实际订单号", algo.algo_id))?;
        let order = client.get_order(symbol, id).await?;
        anyhow::ensure!(
            order.order_id == id && order.confirms_close(symbol, leg, side),
            "止损子订单 {id} 身份或成交尚未核实"
        );
        Ok(order)
    }

    pub(crate) async fn place_stop_market_with_fallback(
        &self,
        client: &BinanceFuturesClient,
        request: NewStopMarketRequest<'_>,
        trigger_price: Decimal,
        current_mark_price: Decimal,
        fallback_close_qty: &str,
        fallback_market_cid: &str,
    ) -> StopMarketOutcome {
        let Some(close_side) = OrderSide::from_exchange_str(request.side) else {
            return StopMarketOutcome::Failed(format!("Invalid stop close side: {}", request.side));
        };
        let pre_triggered =
            PaperBroker::should_trigger_stop_market(close_side, trigger_price, current_mark_price);
        let should_fallback_market = if pre_triggered {
            warn!(
                symbol = request.symbol,
                position_side = request.position_side,
                %trigger_price,
                %current_mark_price,
                "Mark price already breached stop price; executing immediate MARKET stop fallback"
            );
            true
        } else {
            match client
                .place_stop_market_order(NewStopMarketRequest {
                    symbol: request.symbol,
                    side: request.side,
                    position_side: request.position_side,
                    trigger_price: request.trigger_price,
                    quantity: request.quantity,
                    close_position: request.close_position,
                    client_algo_id: request.client_algo_id,
                    working_type: request.working_type,
                })
                .await
            {
                Ok(algo) => return StopMarketOutcome::Placed(algo),
                Err(ExchangeError::WouldImmediatelyTrigger(reason)) => {
                    warn!(
                        symbol = request.symbol,
                        position_side = request.position_side,
                        %reason,
                        "STOP_MARKET rejected with -2021; executing immediate MARKET stop fallback"
                    );
                    true
                }
                Err(err) => {
                    let msg = err.to_string();
                    error!(
                        symbol = request.symbol,
                        position_side = request.position_side,
                        error = %msg,
                        "Failed to place STOP_MARKET order; pausing trading"
                    );
                    let _ = self.state.pause_trading().await;
                    self.state
                        .add_log("ERROR", format!("硬止损单挂单失败（已安全暂停）：{}", msg))
                        .await;
                    return StopMarketOutcome::Failed(msg);
                }
            }
        };

        if !should_fallback_market {
            unreachable!();
        }
        match self
            .submit_market_order(
                client,
                NewMarketOrderRequest {
                    symbol: request.symbol,
                    side: request.side,
                    position_side: request.position_side,
                    quantity: fallback_close_qty,
                    client_order_id: fallback_market_cid,
                    is_closing: true,
                },
            )
            .await
        {
            Ok(resp) => StopMarketOutcome::ImmediateMarketClosed(resp),
            Err(err) => {
                let msg = err.to_string();
                error!(
                    symbol = request.symbol,
                    position_side = request.position_side,
                    error = %msg,
                    "-2021 fallback MARKET close failed; pausing trading"
                );
                let _ = self.state.pause_trading().await;
                self.state
                    .add_log(
                        "ERROR",
                        format!("触发止损降级市价平仓失败（已安全暂停）：{}", msg),
                    )
                    .await;
                if err.execution_status_unknown() {
                    StopMarketOutcome::FallbackUnconfirmed(msg)
                } else {
                    StopMarketOutcome::Failed(msg)
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn replace_stop_market_with_fallback(
        &self,
        client: &BinanceFuturesClient,
        old_algo_id: Option<i64>,
        old_client_algo_id: Option<&str>,
        new_request: NewStopMarketRequest<'_>,
        trigger_price: Decimal,
        current_mark_price: Decimal,
        fallback_close_qty: &str,
        fallback_market_cid: &str,
    ) -> StopMarketOutcome {
        if old_algo_id.is_some() || old_client_algo_id.is_some() {
            let canceled = client
                .cancel_algo_order(new_request.symbol, old_algo_id, old_client_algo_id)
                .await;
            let canceled = canceled.and_then(|algo| {
                anyhow::ensure!(
                    old_algo_id.is_none_or(|id| id == algo.algo_id)
                        && old_client_algo_id.is_none_or(|cid| cid == algo.client_algo_id)
                        && algo.is_terminal(),
                    "止损撤单回报待核对"
                );
                Ok(algo)
            });
            match canceled {
                Ok(algo) if algo.is_triggered() => {
                    return StopMarketOutcome::AlreadyTriggered(algo)
                }
                Ok(_) => {}
                Err(cancel_err) => match client
                    .get_algo_order(new_request.symbol, old_algo_id, old_client_algo_id)
                    .await
                {
                    Ok(Some(existing))
                        if old_algo_id.is_some_and(|id| id != existing.algo_id)
                            || old_client_algo_id
                                .is_some_and(|cid| cid != existing.client_algo_id) =>
                    {
                        let _ = self.state.pause_trading().await;
                        return StopMarketOutcome::Failed("旧止损单身份不一致".into());
                    }
                    Ok(Some(existing)) if existing.is_triggered() => {
                        return StopMarketOutcome::AlreadyTriggered(existing);
                    }
                    Ok(Some(existing)) if !existing.is_terminal() => {
                        let msg = format!("旧止损单撤销失败且未确认终止：{cancel_err}");
                        let _ = self.state.pause_trading().await;
                        self.state.add_log("ERROR", &msg).await;
                        return StopMarketOutcome::Failed(msg);
                    }
                    Ok(Some(_)) | Ok(None) => {}
                    Err(query_err) => {
                        let msg = format!(
                            "旧止损单撤销失败且状态未知（cancel={cancel_err}, query={query_err}），已安全暂停"
                        );
                        let _ = self.state.pause_trading().await;
                        self.state.add_log("ERROR", &msg).await;
                        return StopMarketOutcome::Failed(msg);
                    }
                },
            }
        }
        self.place_stop_market_with_fallback(
            client,
            new_request,
            trigger_price,
            current_mark_price,
            fallback_close_qty,
            fallback_market_cid,
        )
        .await
    }

    #[allow(dead_code)]
    pub(crate) async fn sync_margin_account(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
        shared: bool,
        critical: bool,
    ) -> Result<
        Option<(
            crate::exchange::BinanceAccountAsset,
            chrono::DateTime<Utc>,
            Instant,
        )>,
        String,
    > {
        let account = if critical {
            self.account_cache.refresh_critical(client).await
        } else if shared {
            self.account_cache.get(client).await
        } else {
            self.account_cache.refresh(client).await
        };
        match account {
            Ok(snapshot) => Ok(snapshot
                .account
                .margin_asset_for_symbol(symbol)
                .cloned()
                .map(|asset| (asset, snapshot.received_at, snapshot.received_instant))),
            Err(error) if error.is::<SharedRequestPending>() => {
                debug!(%symbol, "Binance account sync is waiting for a shared request");
                Err("pending".to_string())
            }
            Err(error) => Err(error.to_string()),
        }
    }
}
