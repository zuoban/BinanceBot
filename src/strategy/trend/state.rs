use super::signals::TrendIndicatorSnapshot;
use crate::config::TrendConfig;
use crate::types::{TrendPositionState, TrendRuntimeSummary};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TrendPersistedState {
    pub(crate) position_state: TrendPositionState,
    pub(crate) entry_price: Option<Decimal>,
    pub(crate) entry_atr: Option<Decimal>,
    pub(crate) position_qty: Decimal,
    pub(crate) total_cost_notional: Decimal,
    pub(crate) entry_fees: Decimal,
    pub(crate) stop_loss_price: Option<Decimal>,
    pub(crate) trailing_stop_price: Option<Decimal>,
    pub(crate) trailing_extreme_price: Option<Decimal>,
    pub(crate) active_stop_algo_id: Option<i64>,
    pub(crate) active_stop_client_algo_id: Option<String>,
    pub(crate) pending_close: Option<(String, crate::telegram::TrendEventKind)>,
    #[serde(default)]
    pub(crate) partial_close_net: Decimal,
    pub(crate) last_signal: Option<String>,
    pub(crate) last_processed_kline_close_ms: Option<i64>,
    pub(crate) ignore_signals_until_close_ms: Option<i64>,
    pub(crate) cooldown_remaining: usize,
    pub(crate) indicators: TrendIndicatorSnapshot,
    pub(crate) active_config: TrendConfig,
}

impl TrendPersistedState {
    #[must_use]
    pub(crate) fn new(config: TrendConfig) -> Self {
        Self {
            position_state: TrendPositionState::Flat,
            entry_price: None,
            entry_atr: None,
            position_qty: Decimal::ZERO,
            total_cost_notional: Decimal::ZERO,
            entry_fees: Decimal::ZERO,
            stop_loss_price: None,
            trailing_stop_price: None,
            trailing_extreme_price: None,
            active_stop_algo_id: None,
            active_stop_client_algo_id: None,
            pending_close: None,
            partial_close_net: Decimal::ZERO,
            last_signal: None,
            last_processed_kline_close_ms: None,
            ignore_signals_until_close_ms: None,
            cooldown_remaining: 0,
            indicators: TrendIndicatorSnapshot::default(),
            active_config: config,
        }
    }

    pub(crate) fn record_open(
        &mut self,
        side: TrendPositionState,
        entry_price: Decimal,
        qty: Decimal,
        entry_atr: Option<Decimal>,
        stop_loss_price: Option<Decimal>,
        signal: String,
    ) {
        self.position_state = side;
        self.entry_price = Some(entry_price);
        self.entry_atr = entry_atr;
        self.position_qty = qty;
        self.total_cost_notional = entry_price.saturating_mul(qty);
        self.stop_loss_price = stop_loss_price;
        self.trailing_stop_price = None;
        self.trailing_extreme_price = Some(entry_price);
        self.last_signal = Some(signal);
    }

    pub(crate) fn clear_position(&mut self, signal: Option<String>) {
        self.position_state = TrendPositionState::Flat;
        self.entry_price = None;
        self.entry_atr = None;
        self.position_qty = Decimal::ZERO;
        self.total_cost_notional = Decimal::ZERO;
        self.entry_fees = Decimal::ZERO;
        self.stop_loss_price = None;
        self.trailing_stop_price = None;
        self.trailing_extreme_price = None;
        self.active_stop_algo_id = None;
        self.active_stop_client_algo_id = None;
        self.pending_close = None;
        self.partial_close_net = Decimal::ZERO;
        if let Some(sig) = signal {
            self.last_signal = Some(sig);
        }
    }

    #[must_use]
    pub(crate) fn effective_stop_price(&self) -> Option<Decimal> {
        match (self.stop_loss_price, self.trailing_stop_price) {
            (Some(sl), Some(tr)) => Some(match self.position_state {
                TrendPositionState::Long => sl.max(tr),
                TrendPositionState::Short => sl.min(tr),
                TrendPositionState::Flat => sl,
            }),
            (sl, tr) => sl.or(tr),
        }
    }

    #[must_use]
    pub(crate) fn to_runtime_summary(&self) -> TrendRuntimeSummary {
        TrendRuntimeSummary {
            position_state: self.position_state,
            entry_price: self.entry_price,
            entry_atr: self.entry_atr,
            stop_loss_price: self.stop_loss_price,
            trailing_stop_price: self.trailing_stop_price,
            trailing_extreme_price: self.trailing_extreme_price,
            stop_order_algo_id: self.active_stop_algo_id,
            last_signal: self.last_signal.clone(),
            last_processed_kline_close_ms: self.last_processed_kline_close_ms,
            cooldown_remaining: self.cooldown_remaining,
            latest_atr: self.indicators.atr,
            latest_adx: self.indicators.adx,
            latest_fast_ema: self.indicators.fast_ema,
            latest_slow_ema: self.indicators.slow_ema,
            latest_donchian_high: self.indicators.donchian_high,
            latest_donchian_low: self.indicators.donchian_low,
            latest_supertrend: self.indicators.supertrend,
            latest_supertrend_dir: self.indicators.supertrend_dir.clone(),
            awaiting_post_resume_bar: self.ignore_signals_until_close_ms.is_some(),
        }
    }
}
