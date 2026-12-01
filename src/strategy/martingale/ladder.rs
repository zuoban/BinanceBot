use crate::config::MartingaleConfig;
use crate::strategy::precision::SymbolRules;
use crate::types::GridDirection;
use anyhow::{ensure, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedSafetyOrder {
    pub(crate) index: usize,
    pub(crate) deviation_pct: Decimal,
    pub(crate) price: Decimal,
    pub(crate) notional_usdc: Decimal,
    pub(crate) quantity: Decimal,
}

#[must_use]
#[inline]
pub(crate) fn direction_sign(direction: GridDirection) -> Decimal {
    match direction {
        GridDirection::Long => Decimal::ONE,
        GridDirection::Short => -Decimal::ONE,
    }
}

pub(crate) fn build_safety_ladder(
    base_price: Decimal,
    cfg: &MartingaleConfig,
    rules: &SymbolRules,
) -> Result<Vec<PlannedSafetyOrder>> {
    ensure!(base_price > Decimal::ZERO, "首单基准价格必须大于 0");
    let deviations = cfg.cumulative_deviations_pct()?;
    let sign = direction_sign(cfg.direction);
    let mut ladder = Vec::with_capacity(deviations.len());
    let mut target_notional = cfg.safety_order_usdc;

    for (idx, deviation_pct) in deviations.into_iter().enumerate() {
        let order_index = idx + 1;
        if idx > 0 {
            target_notional = target_notional
                .checked_mul(cfg.volume_scale)
                .ok_or_else(|| anyhow::anyhow!("第 {order_index} 档安全单金额溢出"))?;
        }
        let ratio = Decimal::ONE
            - sign
                * deviation_pct
                    .checked_div(dec!(100))
                    .ok_or_else(|| anyhow::anyhow!("安全单偏离比例计算溢出"))?;
        ensure!(
            ratio > Decimal::ZERO,
            "第 {order_index} 档安全单价格比例 <= 0"
        );
        let raw_price = base_price
            .checked_mul(ratio)
            .ok_or_else(|| anyhow::anyhow!("第 {order_index} 档安全单价格溢出"))?;
        let price = rules.round_price(raw_price);
        ensure!(
            price > Decimal::ZERO && price >= rules.min_price && price <= rules.max_price,
            "第 {order_index} 档安全单价格 ({price}) 超出合约允许范围 [{}..={}]",
            rules.min_price,
            rules.max_price
        );
        let quantity = rules
            .calculate_quantity(price, target_notional)
            .ok_or_else(|| {
                anyhow::anyhow!(
                "第 {order_index} 档安全单数量不满足合约最小下单量 ({}) 或最小名义价值 ({} USDC)",
                rules.min_qty,
                rules.min_notional
            )
            })?;
        let notional_usdc = price
            .checked_mul(quantity)
            .ok_or_else(|| anyhow::anyhow!("第 {order_index} 档安全单名义金额溢出"))?;
        ladder.push(PlannedSafetyOrder {
            index: order_index,
            deviation_pct,
            price,
            notional_usdc,
            quantity,
        });
    }
    Ok(ladder)
}

#[must_use]
pub(crate) fn compute_take_profit_price(
    avg_entry: Decimal,
    cfg: &MartingaleConfig,
    rules: &SymbolRules,
) -> Decimal {
    if avg_entry <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let sign = direction_sign(cfg.direction);
    let factor = Decimal::ONE + sign * (cfg.take_profit_pct / dec!(100));
    let mut rounded = rules.round_price(avg_entry * factor);
    if rounded == rules.round_price(avg_entry) && rules.tick_size > Decimal::ZERO {
        let nudged = match cfg.direction {
            GridDirection::Long => rounded + rules.tick_size,
            GridDirection::Short => (rounded - rules.tick_size).max(rules.tick_size),
        };
        rounded = rules.round_price(nudged);
    }
    rounded
}

#[must_use]
pub(crate) fn compute_stop_loss_price(
    base_price: Decimal,
    cfg: &MartingaleConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if base_price <= Decimal::ZERO {
        return None;
    }
    let sl_pct = cfg.stop_loss_pct?;
    let sign = direction_sign(cfg.direction);
    let factor = Decimal::ONE - sign * (sl_pct / dec!(100));
    if factor <= Decimal::ZERO {
        return None;
    }
    let price = rules.round_price(base_price * factor);
    (price > Decimal::ZERO).then_some(price)
}

#[must_use]
pub(crate) fn compute_trailing_exit_price(
    extreme_price: Decimal,
    direction: GridDirection,
    callback_pct: Decimal,
) -> Decimal {
    if extreme_price <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let sign = direction_sign(direction);
    extreme_price * (Decimal::ONE - sign * (callback_pct / dec!(100)))
}

#[must_use]
pub(crate) fn take_profit_activated(
    mark_price: Decimal,
    take_profit_price: Decimal,
    direction: GridDirection,
) -> bool {
    if mark_price <= Decimal::ZERO || take_profit_price <= Decimal::ZERO {
        return false;
    }
    match direction {
        GridDirection::Long => mark_price >= take_profit_price,
        GridDirection::Short => mark_price <= take_profit_price,
    }
}

#[must_use]
pub(crate) fn trailing_callback_triggered(
    mark_price: Decimal,
    extreme_price: Decimal,
    direction: GridDirection,
    callback_pct: Decimal,
) -> bool {
    if mark_price <= Decimal::ZERO || extreme_price <= Decimal::ZERO {
        return false;
    }
    let exit_price = compute_trailing_exit_price(extreme_price, direction, callback_pct);
    match direction {
        GridDirection::Long => mark_price <= exit_price,
        GridDirection::Short => mark_price >= exit_price,
    }
}
