use crate::server::AppState;
use crate::types::{AccountInfo, GridOrder, OrderSide, PositionInfo, TickerInfo};
use rust_decimal::Decimal;
use std::collections::HashMap;
use tracing::error;

// Paper accounts have no exchange-provided leverage until one is explicitly set.
// Treat the default zero as 1x so a missing leverage never understates margin.
pub(crate) fn update_paper_account(
    position: &mut PositionInfo,
    account: &mut AccountInfo,
    ticker: &TickerInfo,
) {
    let price = ticker.grid_reference_price();
    if price > Decimal::ZERO {
        position.mark_price = price;
    }
    position.unrealized_pnl = if position.size.is_zero() || position.mark_price <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        let diff = position.mark_price.saturating_sub(position.entry_price);
        diff.checked_mul(position.size).unwrap_or_else(|| {
            if diff.is_sign_negative() == position.size.is_sign_negative() {
                Decimal::MAX
            } else {
                Decimal::MIN
            }
        })
    };
    account.unrealized_profit = position.unrealized_pnl;
    account.margin_balance = account
        .total_wallet_balance
        .saturating_add(position.unrealized_pnl);
    account.available_balance = account
        .margin_balance
        .saturating_sub(position.position_margin());
    account.update_time = if ticker.mark_price > Decimal::ZERO {
        ticker.mark_update_time
    } else {
        ticker.update_time
    };
}

pub(crate) struct PaperBroker;

impl PaperBroker {
    pub(crate) async fn update_valuation(state: &AppState) {
        let (strategy_id, symbol) = {
            let config = state.config.read().await;
            (
                state.strategy_id().to_string(),
                config.exchange.symbol.clone(),
            )
        };
        let ticker = state.ticker.read().await.clone();
        let mut position = state.position.write().await;
        let mut account = state.account.write().await;
        update_paper_account(&mut position, &mut account, &ticker);
        if let Err(error) =
            state
                .db
                .shared_paper_account_for_strategy(&strategy_id, &symbol, &position, &account)
        {
            error!(%error, "Could not value shared paper account");
            state
                .paper_restore_failed
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    pub(crate) async fn insert_order(state: &AppState, order: &mut GridOrder) -> bool {
        let mut active_orders = state.active_orders.write().await;
        if state.is_shutting_down() {
            return false;
        }
        order.order_id = Some(rand::random::<i64>().saturating_abs());
        active_orders.insert(order.client_order_id.clone(), order.clone());
        true
    }

    pub(crate) fn collect_limit_fill_candidates(
        orders: &HashMap<String, GridOrder>,
        current_price: Decimal,
    ) -> Vec<GridOrder> {
        let mut filled_orders = Vec::new();
        for order in orders.values() {
            let crossed = match order.side {
                OrderSide::Buy => current_price <= order.price,
                OrderSide::Sell => current_price >= order.price,
            };
            if crossed {
                filled_orders.push(order.clone());
            }
        }
        filled_orders.sort_by(|a, b| {
            a.side
                .as_str()
                .cmp(b.side.as_str())
                .then_with(|| {
                    if a.side == OrderSide::Buy {
                        b.price.cmp(&a.price)
                    } else {
                        a.price.cmp(&b.price)
                    }
                })
                .then_with(|| a.client_order_id.cmp(&b.client_order_id))
        });
        filled_orders
    }

    #[must_use]
    pub(crate) fn should_trigger_stop_market(
        close_side: OrderSide,
        stop_price: Decimal,
        mark_price: Decimal,
    ) -> bool {
        if stop_price <= Decimal::ZERO || mark_price <= Decimal::ZERO {
            return false;
        }
        match close_side {
            OrderSide::Sell => mark_price <= stop_price,
            OrderSide::Buy => mark_price >= stop_price,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PaperStopOrder {
    pub(crate) client_algo_id: String,
    pub(crate) symbol: String,
    pub(crate) close_side: OrderSide,
    pub(crate) position_side: String,
    pub(crate) trigger_price: Decimal,
    pub(crate) quantity: Option<Decimal>,
}

impl PaperStopOrder {
    #[must_use]
    pub(crate) fn is_triggered(&self, mark_price: Decimal) -> bool {
        PaperBroker::should_trigger_stop_market(self.close_side, self.trigger_price, mark_price)
    }
}
