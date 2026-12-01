use crate::config::GridConfig;
use crate::server::state::AppState;
use crate::types::{
    is_timestamp_fresh, max_reconciliation_age_secs, GridDirection, GridOrder, PositionInfo,
    TickerInfo,
};
use chrono::Utc;
use rust_decimal::Decimal;

pub(crate) struct RiskGuardEvaluator;

impl RiskGuardEvaluator {
    pub(crate) fn opening_exposure_usdc<'a>(
        direction: GridDirection,
        position_size: Decimal,
        mark_price: Decimal,
        orders: impl IntoIterator<Item = &'a GridOrder>,
    ) -> Decimal {
        let Some(mut total) = direction
            .position_quantity(position_size)
            .checked_mul(mark_price)
        else {
            return Decimal::MAX;
        };
        for order in orders
            .into_iter()
            .filter(|order| order.side == direction.opening_side())
        {
            let Some(notional) = order.price.checked_mul(order.quantity) else {
                return Decimal::MAX;
            };
            let Some(next) = total.checked_add(notional) else {
                return Decimal::MAX;
            };
            total = next;
        }
        total
    }

    pub(crate) fn liquidation_too_close(
        size: Decimal,
        mark: Decimal,
        liquidation: Decimal,
        threshold_pct: Option<Decimal>,
    ) -> bool {
        let Some(threshold) = threshold_pct else {
            return false;
        };
        if size.is_zero() || mark <= Decimal::ZERO || liquidation <= Decimal::ZERO {
            return false;
        }
        let Some(gap) = (if size > Decimal::ZERO {
            mark.checked_sub(liquidation)
        } else {
            liquidation.checked_sub(mark)
        }) else {
            return true;
        };
        if gap <= Decimal::ZERO {
            return true;
        }
        let (Some(lhs), Some(rhs)) = (
            gap.checked_mul(Decimal::ONE_HUNDRED),
            threshold.checked_mul(mark),
        ) else {
            return true;
        };
        lhs <= rhs
    }

    pub(crate) fn mark_price_is_fresh(ticker: &TickerInfo) -> bool {
        ticker.mark_price_is_fresh(Utc::now())
    }

    pub(crate) fn position_mark_is_fresh(sync_interval_secs: u64, position: &PositionInfo) -> bool {
        let max_age = max_reconciliation_age_secs(sync_interval_secs);
        position.mark_price > Decimal::ZERO
            && position
                .update_time
                .is_some_and(|time| is_timestamp_fresh(time, Utc::now(), max_age))
    }

    pub(crate) fn position_valuation_price(
        sync_interval_secs: u64,
        position: &PositionInfo,
        ticker: &TickerInfo,
    ) -> Decimal {
        position.valuation_price_with_freshness(
            ticker,
            Self::mark_price_is_fresh(ticker),
            Self::position_mark_is_fresh(sync_interval_secs, position),
        )
    }

    pub(crate) async fn global_position_limit_blocked(state: &AppState) -> bool {
        let Some(global) = state.global_limit() else {
            return false;
        };
        if state
            .config
            .read()
            .await
            .global_max_position_notional
            .is_some()
            && !global
                .membership_ready
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            return true;
        }
        global.check().await
    }

    #[allow(dead_code)]
    pub(crate) async fn opening_suspended_at_limit(
        state: &AppState,
        sync_interval_secs: u64,
        grid: GridConfig,
    ) -> bool {
        let cap = grid.max_position_usdc.filter(|limit| {
            *limit > Decimal::ZERO
                && grid.cancel_opening_on_max_position
                && !grid.pause_on_max_position
        });
        if cap.is_none() && grid.min_liquidation_distance_pct.is_none() {
            return false;
        }
        let position = state.position.read().await;
        let size = position.size;
        let liquidation_price = position.liquidation_price;
        let liquidation_guard =
            grid.min_liquidation_distance_pct.is_some() && liquidation_price > Decimal::ZERO;
        if size.is_zero() || (cap.is_none() && !liquidation_guard) {
            return false;
        }
        let ticker = state.ticker.read().await;
        let price = if Self::mark_price_is_fresh(&ticker) {
            ticker.mark_price
        } else if Self::position_mark_is_fresh(sync_interval_secs, &position) {
            position.mark_price
        } else {
            return true;
        };
        drop(ticker);
        drop(position);
        if cap.is_some_and(|limit| {
            size.abs()
                .checked_mul(price)
                .is_none_or(|notional| notional >= limit)
        }) {
            return true;
        }
        Self::liquidation_too_close(
            size,
            price,
            liquidation_price,
            grid.min_liquidation_distance_pct,
        )
    }
}
