use super::ladder::{compute_stop_loss_price, compute_take_profit_price};
use crate::config::MartingaleConfig;
use crate::strategy::precision::SymbolRules;
use crate::types::{MartingalePhase, MartingaleRuntimeSummary};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MartingalePersistedState {
    pub(crate) phase: MartingalePhase,
    pub(crate) round_id: u64,
    pub(crate) base_entry_price: Option<Decimal>,
    pub(crate) avg_entry_price: Option<Decimal>,
    pub(crate) total_cost_notional: Decimal,
    pub(crate) position_qty: Decimal,
    pub(crate) filled_safety_indices: BTreeSet<usize>,
    pub(crate) active_safety_client_order_ids: BTreeMap<usize, String>,
    pub(crate) active_tp_client_order_id: Option<String>,
    pub(crate) active_base_client_order_id: Option<String>,
    pub(crate) active_stop_algo_id: Option<i64>,
    pub(crate) active_stop_client_algo_id: Option<String>,
    pub(crate) pending_close: Option<(String, crate::telegram::MartingaleRoundOutcome)>,
    pub(crate) trailing_extreme_price: Option<Decimal>,
    pub(crate) active_round_config: MartingaleConfig,
    pub(crate) next_round_config: Option<MartingaleConfig>,
    pub(crate) round_started_at: Option<DateTime<Utc>>,
    pub(crate) round_realized_pnl: Decimal,
    pub(crate) round_fees: Decimal,
    pub(crate) last_rsi: Option<Decimal>,
    pub(crate) last_rsi_kline_close_ms: Option<i64>,
    #[serde(default)]
    pub(crate) last_trend_ema: Option<Decimal>,
    #[serde(default)]
    pub(crate) last_trend_close: Option<Decimal>,
    #[serde(default)]
    pub(crate) last_trend_kline_close_ms: Option<i64>,
    #[serde(default)]
    pub(crate) cooldown_remaining_bars: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HotConfigOutcome {
    pub(crate) refresh_tp: bool,
    pub(crate) refresh_sl: bool,
    pub(crate) next_round_queued: bool,
    pub(crate) resync_kline: bool,
}

impl MartingalePersistedState {
    #[must_use]
    pub(crate) fn new(config: MartingaleConfig) -> Self {
        Self {
            phase: MartingalePhase::Idle,
            round_id: 0,
            base_entry_price: None,
            avg_entry_price: None,
            total_cost_notional: Decimal::ZERO,
            position_qty: Decimal::ZERO,
            filled_safety_indices: BTreeSet::new(),
            active_safety_client_order_ids: BTreeMap::new(),
            active_tp_client_order_id: None,
            active_base_client_order_id: None,
            active_stop_algo_id: None,
            active_stop_client_algo_id: None,
            pending_close: None,
            trailing_extreme_price: None,
            active_round_config: config,
            next_round_config: None,
            round_started_at: None,
            round_realized_pnl: Decimal::ZERO,
            round_fees: Decimal::ZERO,
            last_rsi: None,
            last_rsi_kline_close_ms: None,
            last_trend_ema: None,
            last_trend_close: None,
            last_trend_kline_close_ms: None,
            cooldown_remaining_bars: 0,
        }
    }

    pub(crate) fn record_entry_fill(&mut self, price: Decimal, qty: Decimal, is_base: bool) {
        if qty <= Decimal::ZERO || price <= Decimal::ZERO {
            return;
        }
        if is_base && self.base_entry_price.is_none() {
            self.base_entry_price = Some(price);
        }
        let added_cost = price.saturating_mul(qty);
        self.total_cost_notional = self.total_cost_notional.saturating_add(added_cost);
        self.position_qty = self.position_qty.saturating_add(qty);
        if self.position_qty > Decimal::ZERO {
            self.avg_entry_price = Some(self.total_cost_notional / self.position_qty);
        }
    }

    /// Apply hot configuration updates respecting active-round parameter boundaries:
    /// - Idle / WaitingEntry: all parameters take effect immediately.
    /// - ActiveRound / TrailingTakeProfit: TP/Trailing/SL/auto_restart/risk caps apply immediately;
    ///   ladder geometry, base sizing, RSI filter, and post-only flags queue into `next_round_config`.
    pub(crate) fn apply_hot_config(&mut self, incoming: MartingaleConfig) -> HotConfigOutcome {
        let mut outcome = HotConfigOutcome::default();
        if matches!(
            self.phase,
            MartingalePhase::Idle | MartingalePhase::WaitingEntry
        ) && self.position_qty.is_zero()
            && self.active_base_client_order_id.is_none()
        {
            outcome.resync_kline = self.active_round_config.entry_rsi != incoming.entry_rsi
                || self.active_round_config.trend_ema_filter != incoming.trend_ema_filter
                || ((self.active_round_config.stop_loss_cooldown_bars > 0)
                    != (incoming.stop_loss_cooldown_bars > 0));
            self.cooldown_remaining_bars = self
                .cooldown_remaining_bars
                .min(incoming.stop_loss_cooldown_bars);
            self.active_round_config = incoming;
            self.next_round_config = None;
            return outcome;
        }

        let current = &mut self.active_round_config;
        let tp_changed = current.take_profit_pct != incoming.take_profit_pct
            || current.trailing_tp_callback_pct != incoming.trailing_tp_callback_pct;
        let sl_changed = current.stop_loss_pct != incoming.stop_loss_pct;

        current.take_profit_pct = incoming.take_profit_pct;
        current.trailing_tp_callback_pct = incoming.trailing_tp_callback_pct;
        current.stop_loss_pct = incoming.stop_loss_pct;
        current.auto_restart = incoming.auto_restart;
        current.stop_after_stop_loss = incoming.stop_after_stop_loss;
        current.stop_loss_cooldown_bars = incoming.stop_loss_cooldown_bars;
        current.max_position_usdc = incoming.max_position_usdc;
        current.min_liquidation_distance_pct = incoming.min_liquidation_distance_pct;

        let next_round_fields_differ = current.base_order_usdc != incoming.base_order_usdc
            || current.safety_order_usdc != incoming.safety_order_usdc
            || current.max_safety_orders != incoming.max_safety_orders
            || current.price_deviation_pct != incoming.price_deviation_pct
            || current.step_scale != incoming.step_scale
            || current.volume_scale != incoming.volume_scale
            || current.active_safety_window != incoming.active_safety_window
            || current.entry_rsi != incoming.entry_rsi
            || current.trend_ema_filter != incoming.trend_ema_filter
            || current.base_order_type != incoming.base_order_type
            || current.post_only_safety != incoming.post_only_safety;

        if next_round_fields_differ {
            outcome.resync_kline = self.next_round_config.as_ref().map_or(
                self.active_round_config.entry_rsi != incoming.entry_rsi
                    || self.active_round_config.trend_ema_filter != incoming.trend_ema_filter,
                |prev| {
                    prev.entry_rsi != incoming.entry_rsi
                        || prev.trend_ema_filter != incoming.trend_ema_filter
                },
            );
            self.next_round_config = Some(incoming);
            outcome.next_round_queued = true;
        } else {
            self.next_round_config = None;
        }

        outcome.refresh_tp = tp_changed && self.phase == MartingalePhase::ActiveRound;
        outcome.refresh_sl = sl_changed
            && matches!(
                self.phase,
                MartingalePhase::ActiveRound | MartingalePhase::TrailingTakeProfit
            );
        outcome
    }

    /// Promote any queued `next_round_config` and clear active round tracking for the next cycle.
    pub(crate) fn reset_for_next_round(&mut self) -> bool {
        let mut resync_kline = false;
        if let Some(mut next_cfg) = self.next_round_config.take() {
            // Preserve the most recent immediate-scope toggles already updated on active_round_config.
            next_cfg.take_profit_pct = self.active_round_config.take_profit_pct;
            next_cfg.trailing_tp_callback_pct = self.active_round_config.trailing_tp_callback_pct;
            next_cfg.stop_loss_pct = self.active_round_config.stop_loss_pct;
            next_cfg.auto_restart = self.active_round_config.auto_restart;
            next_cfg.stop_after_stop_loss = self.active_round_config.stop_after_stop_loss;
            next_cfg.stop_loss_cooldown_bars = self.active_round_config.stop_loss_cooldown_bars;
            next_cfg.max_position_usdc = self.active_round_config.max_position_usdc;
            next_cfg.min_liquidation_distance_pct =
                self.active_round_config.min_liquidation_distance_pct;
            resync_kline = self.active_round_config.entry_rsi != next_cfg.entry_rsi
                || self.active_round_config.trend_ema_filter != next_cfg.trend_ema_filter;
            self.active_round_config = next_cfg;
        }
        self.phase = MartingalePhase::Idle;
        self.base_entry_price = None;
        self.avg_entry_price = None;
        self.total_cost_notional = Decimal::ZERO;
        self.position_qty = Decimal::ZERO;
        self.filled_safety_indices.clear();
        self.active_safety_client_order_ids.clear();
        self.active_tp_client_order_id = None;
        self.active_base_client_order_id = None;
        self.active_stop_algo_id = None;
        self.active_stop_client_algo_id = None;
        self.pending_close = None;
        self.trailing_extreme_price = None;
        self.round_started_at = None;
        self.round_realized_pnl = Decimal::ZERO;
        self.round_fees = Decimal::ZERO;
        resync_kline
    }

    #[must_use]
    pub(crate) fn to_runtime_summary(&self, rules: &SymbolRules) -> MartingaleRuntimeSummary {
        let take_profit_price = self
            .avg_entry_price
            .map(|avg| compute_take_profit_price(avg, &self.active_round_config, rules))
            .filter(|price| *price > Decimal::ZERO);
        let stop_loss_price = self
            .base_entry_price
            .and_then(|base| compute_stop_loss_price(base, &self.active_round_config, rules));
        MartingaleRuntimeSummary {
            phase: self.phase,
            round_id: self.round_id,
            base_entry_price: self.base_entry_price,
            avg_entry_price: self.avg_entry_price,
            filled_safety_orders: self.filled_safety_indices.len(),
            max_safety_orders: self.active_round_config.max_safety_orders,
            take_profit_price,
            stop_loss_price,
            trailing_peak_price: self.trailing_extreme_price,
            stop_order_algo_id: self.active_stop_algo_id,
            last_rsi: self.last_rsi,
            last_trend_ema: self.last_trend_ema,
            cooldown_remaining_bars: self.cooldown_remaining_bars,
            pending_next_round_config: self.next_round_config.is_some(),
        }
    }
}
