use super::*;

pub(super) const GRID_ORDER_PREFIX: &str = "gb_";

/// Binance Futures allows at most 36 characters for newClientOrderId.
pub(super) fn new_grid_client_order_id(side: OrderSide) -> String {
    let mut uuid_buf = [0u8; 32];
    let uuid = Uuid::new_v4().simple().encode_lower(&mut uuid_buf);
    let side_code = match side {
        OrderSide::Buy => "b",
        OrderSide::Sell => "s",
    };
    let mut id = String::with_capacity(35);
    id.push_str(GRID_ORDER_PREFIX);
    id.push_str(side_code);
    id.push('_');
    id.push_str(&uuid[..30]);
    id
}

#[must_use]
#[inline]
pub(super) fn is_grid_order(client_order_id: &str) -> bool {
    client_order_id.starts_with(GRID_ORDER_PREFIX)
}

#[must_use]
#[inline]
pub(super) fn unresolved_filled_quantity(order: &BinanceOrderResponse) -> bool {
    order.status == "FILLED" && order.executed_qty <= Decimal::ZERO
}

/// All idle orders follow the window. Partial executions finish on their existing order.
#[must_use]
#[inline]
pub(super) fn is_window_order(order: &GridOrder) -> bool {
    is_grid_order(&order.client_order_id)
        && order.status == OrderStatus::New
        && !matches!(
            order.purpose,
            OrderPurpose::Reverse | OrderPurpose::ManualClose
        )
}

pub(super) use crate::strategy::core::paper_broker::update_paper_account;

#[must_use]
#[inline]
pub(super) fn within_grid_spacing(
    a: Decimal,
    b: Decimal,
    interval: Decimal,
    tick_size: Decimal,
) -> bool {
    let spacing = interval.max(tick_size);
    a.checked_sub(b).is_some_and(|diff| diff.abs() < spacing)
}

#[must_use]
#[inline]
pub(super) fn has_nearby_grid_order(
    prices: &[Decimal],
    target: Decimal,
    grid_interval: Decimal,
    tick_size: Decimal,
) -> bool {
    prices
        .iter()
        .any(|&price| within_grid_spacing(price, target, grid_interval, tick_size))
}

/// Same-side active orders reserve their current price level.
pub(super) fn grid_level_occupied<'a>(
    orders: impl IntoIterator<Item = &'a GridOrder>,
    side: OrderSide,
    price: Decimal,
    interval: Decimal,
    tick_size: Decimal,
) -> bool {
    orders.into_iter().any(|order| {
        order.side == side && within_grid_spacing(order.price, price, interval, tick_size)
    })
}

pub(super) fn reserved_closing_quantity<'a>(
    direction: GridDirection,
    orders: impl IntoIterator<Item = &'a GridOrder>,
) -> Decimal {
    orders
        .into_iter()
        .filter(|o| o.side == direction.closing_side())
        .fold(Decimal::ZERO, |acc, o| {
            acc.checked_add(o.quantity).unwrap_or(Decimal::MAX)
        })
}

pub(super) fn closing_quantity_available<'a>(
    direction: GridDirection,
    position_size: Decimal,
    orders: impl IntoIterator<Item = &'a GridOrder>,
) -> Decimal {
    direction
        .position_quantity(position_size)
        .checked_sub(reserved_closing_quantity(direction, orders))
        .unwrap_or(Decimal::ZERO)
        .max(Decimal::ZERO)
}

#[cfg(test)]
pub(super) fn reserved_sell_quantity(orders: &[GridOrder]) -> Decimal {
    reserved_closing_quantity(GridDirection::Long, orders)
}

#[cfg(test)]
pub(super) fn sell_quantity_available(position_size: Decimal, orders: &[GridOrder]) -> Decimal {
    closing_quantity_available(GridDirection::Long, position_size, orders)
}
