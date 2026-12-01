use super::{
    compute_buy_hold_benchmark, compute_trade_metrics, downsample_curve, validate_candles_basic,
    BacktestCurvePoint, BacktestReport, BacktestRunOutput, Candle, FUNDING_PERIOD_MS,
    MAX_SWEEP_COMBINATIONS,
};
use crate::config::{MartingaleBaseOrderType, MartingaleConfig};
use crate::strategy::indicators::{Ema, Rsi};
use crate::strategy::martingale::ladder::{
    build_safety_ladder, compute_stop_loss_price, compute_take_profit_price,
    compute_trailing_exit_price, take_profit_activated, trailing_callback_triggered,
    PlannedSafetyOrder,
};
use crate::strategy::precision::SymbolRules;
use crate::types::{apply_fill_to_position, kline_interval_duration_ms, GridDirection, OrderSide};
use anyhow::{bail, ensure, Context, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone)]
pub(crate) struct MartingaleBacktestParams {
    pub(crate) config: MartingaleConfig,
    pub(crate) rules: SymbolRules,
    pub(crate) maker_fee_rate: Decimal,
    pub(crate) taker_fee_rate: Decimal,
    pub(crate) slippage_bps: Decimal,
    pub(crate) funding_rate_8h: Decimal,
    pub(crate) capital: Decimal,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct MartingaleSweepInput {
    pub(crate) price_deviation_pct: Vec<Decimal>,
    pub(crate) step_scale: Vec<Decimal>,
    pub(crate) volume_scale: Vec<Decimal>,
    pub(crate) take_profit_pct: Vec<Decimal>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct MartingaleSweepRow {
    pub(crate) price_deviation_pct: Decimal,
    pub(crate) step_scale: Decimal,
    pub(crate) volume_scale: Decimal,
    pub(crate) take_profit_pct: Decimal,
    pub(crate) report: BacktestReport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SimPhase {
    Idle,
    WaitingEntry,
    ActiveRound,
    TrailingTakeProfit,
}

struct ClosedBarTracker {
    interval_ms: i64,
    fallback_step_ms: i64,
}

impl ClosedBarTracker {
    fn new(interval: &str, candles: &[Candle]) -> Self {
        let interval_ms = kline_interval_duration_ms(interval)
            .unwrap_or(60_000)
            .max(1);
        let fallback_step_ms = candles
            .windows(2)
            .map(|w| w[1].time_ms.saturating_sub(w[0].time_ms))
            .find(|&d| d > 0)
            .unwrap_or(interval_ms);
        Self {
            interval_ms,
            fallback_step_ms,
        }
    }

    fn closes_on_candle(&self, candle_time_ms: i64, next_time_ms: Option<i64>) -> bool {
        let cur_bucket = candle_time_ms.div_euclid(self.interval_ms);
        let next_ts =
            next_time_ms.unwrap_or_else(|| candle_time_ms.saturating_add(self.fallback_step_ms));
        next_ts.div_euclid(self.interval_ms) != cur_bucket
    }
}

struct MartingaleSim<'a> {
    p: &'a MartingaleBacktestParams,
    phase: SimPhase,
    size: Decimal,
    entry: Decimal,
    base_price: Option<Decimal>,
    total_cost_notional: Decimal,
    total_qty: Decimal,
    ladder: Vec<PlannedSafetyOrder>,
    filled_safeties: BTreeSet<usize>,
    active_safeties: Vec<PlannedSafetyOrder>,
    tp_price: Option<Decimal>,
    sl_price: Option<Decimal>,
    trailing_extreme: Option<Decimal>,
    round_realized: Decimal,
    round_fees: Decimal,
    round_funding: Decimal,
    market: Decimal,
    realized: Decimal,
    maker_fees: Decimal,
    taker_fees: Decimal,
    funding: Decimal,
    fills: u64,
    buys: u64,
    sells: u64,
    rounds_completed: u64,
    winning_rounds: u64,
    stop_loss_hits: u64,
    gross_profit: Decimal,
    gross_loss: Decimal,
    peak_equity: Decimal,
    max_drawdown: Decimal,
    peak_notional: Decimal,
    paused: Option<(i64, String)>,
    rsi: Option<Rsi>,
    rsi_ready_value: Option<Decimal>,
    trend_ema: Option<Ema>,
    trend_ema_ready_value: Option<Decimal>,
    sl_cooldown_remaining: usize,
    sl_triggered_this_candle: bool,
}

impl<'a> MartingaleSim<'a> {
    fn new(p: &'a MartingaleBacktestParams, start_price: Decimal) -> Result<Self> {
        let rsi = match &p.config.entry_rsi {
            Some(cfg) => Some(Rsi::new(cfg.period)?),
            None => None,
        };
        let trend_ema = match &p.config.trend_ema_filter {
            Some(cfg) => Some(Ema::new(cfg.period)?),
            None => None,
        };
        Ok(Self {
            p,
            phase: SimPhase::Idle,
            size: Decimal::ZERO,
            entry: Decimal::ZERO,
            base_price: None,
            total_cost_notional: Decimal::ZERO,
            total_qty: Decimal::ZERO,
            ladder: Vec::new(),
            filled_safeties: BTreeSet::new(),
            active_safeties: Vec::new(),
            tp_price: None,
            sl_price: None,
            trailing_extreme: None,
            round_realized: Decimal::ZERO,
            round_fees: Decimal::ZERO,
            round_funding: Decimal::ZERO,
            market: start_price,
            realized: Decimal::ZERO,
            maker_fees: Decimal::ZERO,
            taker_fees: Decimal::ZERO,
            funding: Decimal::ZERO,
            fills: 0,
            buys: 0,
            sells: 0,
            rounds_completed: 0,
            winning_rounds: 0,
            stop_loss_hits: 0,
            gross_profit: Decimal::ZERO,
            gross_loss: Decimal::ZERO,
            peak_equity: Decimal::ZERO,
            max_drawdown: Decimal::ZERO,
            peak_notional: Decimal::ZERO,
            paused: None,
            rsi,
            rsi_ready_value: None,
            trend_ema,
            trend_ema_ready_value: None,
            sl_cooldown_remaining: 0,
            sl_triggered_this_candle: false,
        })
    }

    fn fees(&self) -> Decimal {
        self.maker_fees.saturating_add(self.taker_fees)
    }

    fn net_realized(&self) -> Decimal {
        self.realized
            .saturating_sub(self.fees())
            .saturating_sub(self.funding)
    }

    fn unrealized(&self) -> Decimal {
        if self.size.is_zero() {
            Decimal::ZERO
        } else {
            self.market
                .checked_sub(self.entry)
                .and_then(|diff| diff.checked_mul(self.size))
                .unwrap_or(Decimal::ZERO)
        }
    }

    fn equity(&self) -> Decimal {
        self.net_realized().saturating_add(self.unrealized())
    }

    fn record_drawdown_and_peak(&mut self) {
        let equity = self.equity();
        self.peak_equity = self.peak_equity.max(equity);
        self.max_drawdown = self
            .max_drawdown
            .max(self.peak_equity.saturating_sub(equity).max(Decimal::ZERO));
        self.peak_notional = self.peak_notional.max(
            self.size
                .abs()
                .checked_mul(self.market)
                .unwrap_or(Decimal::MAX),
        );
    }

    fn apply_slippage(&self, side: OrderSide, price: Decimal, is_maker: bool) -> Decimal {
        if is_maker || self.p.slippage_bps.is_zero() {
            return price;
        }
        let slip = self.p.slippage_bps / dec!(10_000);
        match side {
            OrderSide::Buy => price * (Decimal::ONE + slip),
            OrderSide::Sell => (price * (Decimal::ONE - slip)).max(self.p.rules.tick_size),
        }
    }

    fn execute_fill(
        &mut self,
        side: OrderSide,
        raw_price: Decimal,
        qty: Decimal,
        is_maker: bool,
    ) -> Decimal {
        let exec_price = self.apply_slippage(side, raw_price, is_maker);
        let (new_size, new_entry, realized_delta) =
            apply_fill_to_position(self.size, self.entry, side, exec_price, qty);
        self.size = new_size;
        self.entry = new_entry;
        self.realized = self.realized.saturating_add(realized_delta);
        self.round_realized = self.round_realized.saturating_add(realized_delta);

        let notional = exec_price.saturating_mul(qty);
        let rate = if is_maker {
            self.p.maker_fee_rate
        } else {
            self.p.taker_fee_rate
        };
        let fee = notional.saturating_mul(rate);
        if is_maker {
            self.maker_fees = self.maker_fees.saturating_add(fee);
        } else {
            self.taker_fees = self.taker_fees.saturating_add(fee);
        }
        self.round_fees = self.round_fees.saturating_add(fee);
        self.fills = self.fills.saturating_add(1);
        if side == OrderSide::Buy {
            self.buys = self.buys.saturating_add(1);
        } else {
            self.sells = self.sells.saturating_add(1);
        }
        exec_price
    }

    fn refresh_safety_window_and_tp(&mut self) {
        if self.phase != SimPhase::ActiveRound {
            return;
        }
        self.active_safeties.clear();
        let current_notional = self.size.abs().saturating_mul(self.market);
        let mut projected = current_notional;
        for item in &self.ladder {
            if self.filled_safeties.contains(&item.index) {
                continue;
            }
            if self.active_safeties.len() >= self.p.config.active_safety_window {
                break;
            }
            if let Some(cap) = self.p.config.max_position_usdc {
                if projected + item.notional_usdc > cap {
                    break;
                }
            }
            projected += item.notional_usdc;
            self.active_safeties.push(item.clone());
        }
        if self.p.config.trailing_tp_callback_pct.is_none() && self.total_qty > Decimal::ZERO {
            let avg = self.total_cost_notional / self.total_qty;
            self.tp_price = Some(compute_take_profit_price(
                avg,
                &self.p.config,
                &self.p.rules,
            ));
        }
    }

    fn open_round(&mut self, ref_price: Decimal, now_ms: i64) {
        let is_maker = self.p.config.base_order_type == MartingaleBaseOrderType::Limit;
        let qty = if is_maker {
            self.p
                .rules
                .calculate_quantity(ref_price, self.p.config.base_order_usdc)
        } else {
            let raw = self.p.config.base_order_usdc / ref_price;
            let q = self.p.rules.round_market_quantity(raw);
            let min_q = self.p.rules.market_min_qty.max(self.p.rules.min_qty);
            (q >= min_q && q * ref_price >= self.p.rules.min_notional).then_some(q)
        };
        let Some(qty) = qty else {
            self.paused = Some((
                now_ms,
                "首单数量不满足合约最小下单量或最小名义价值".to_string(),
            ));
            return;
        };
        let open_side = self.p.config.direction.opening_side();
        // Reset per-round accumulators BEFORE executing base fill so base order fee is included.
        self.round_realized = Decimal::ZERO;
        self.round_fees = Decimal::ZERO;
        self.round_funding = Decimal::ZERO;
        let exec_price = self.execute_fill(open_side, ref_price, qty, is_maker);
        self.phase = SimPhase::ActiveRound;
        self.base_price = Some(exec_price);
        self.total_cost_notional = exec_price.saturating_mul(qty);
        self.total_qty = qty;
        self.filled_safeties.clear();
        self.trailing_extreme = None;
        self.ladder =
            build_safety_ladder(exec_price, &self.p.config, &self.p.rules).unwrap_or_default();
        self.sl_price = compute_stop_loss_price(exec_price, &self.p.config, &self.p.rules);
        self.tp_price = Some(compute_take_profit_price(
            exec_price,
            &self.p.config,
            &self.p.rules,
        ));
        self.refresh_safety_window_and_tp();
    }

    fn close_round(
        &mut self,
        exit_price: Decimal,
        is_maker: bool,
        is_stop_loss: bool,
        now_ms: i64,
    ) {
        let close_side = self.p.config.direction.closing_side();
        let qty = self.size.abs();
        if qty > Decimal::ZERO {
            self.execute_fill(close_side, exit_price, qty, is_maker);
        }
        let round_net = self.round_realized - self.round_fees - self.round_funding;
        self.rounds_completed = self.rounds_completed.saturating_add(1);
        if round_net > Decimal::ZERO {
            self.winning_rounds = self.winning_rounds.saturating_add(1);
            self.gross_profit = self.gross_profit.saturating_add(round_net);
        } else if round_net < Decimal::ZERO {
            self.gross_loss = self.gross_loss.saturating_add(round_net.abs());
        }
        if is_stop_loss {
            self.stop_loss_hits = self.stop_loss_hits.saturating_add(1);
            self.sl_triggered_this_candle = true;
        }
        self.phase = SimPhase::Idle;
        self.base_price = None;
        self.total_cost_notional = Decimal::ZERO;
        self.total_qty = Decimal::ZERO;
        self.ladder.clear();
        self.filled_safeties.clear();
        self.active_safeties.clear();
        self.tp_price = None;
        self.sl_price = None;
        self.trailing_extreme = None;
        self.round_realized = Decimal::ZERO;
        self.round_fees = Decimal::ZERO;
        self.round_funding = Decimal::ZERO;

        if !self.p.config.auto_restart || (is_stop_loss && self.p.config.stop_after_stop_loss) {
            let reason = if is_stop_loss {
                "触发硬止损且配置止损后暂停"
            } else {
                "单轮止盈后未启用自动重开"
            };
            self.paused = Some((now_ms, reason.to_string()));
        } else if is_stop_loss && self.p.config.stop_loss_cooldown_bars > 0 {
            self.sl_cooldown_remaining = self.p.config.stop_loss_cooldown_bars;
        }
    }

    fn rsi_allows_entry(&self) -> bool {
        let Some(filter) = &self.p.config.entry_rsi else {
            return true;
        };
        let Some(val) = self.rsi_ready_value else {
            return false;
        };
        match self.p.config.direction {
            GridDirection::Long => val < filter.threshold,
            GridDirection::Short => val > filter.threshold,
        }
    }

    fn entry_allows_open(&self, price: Decimal) -> bool {
        if self.sl_cooldown_remaining > 0 {
            return false;
        }
        if !self.rsi_allows_entry() {
            return false;
        }
        if self.p.config.trend_ema_filter.is_some() {
            let Some(ema) = self.trend_ema_ready_value else {
                return false;
            };
            let trend_ok = match self.p.config.direction {
                GridDirection::Long => price > ema,
                GridDirection::Short => price < ema,
            };
            if !trend_ok {
                return false;
            }
        }
        true
    }

    fn move_to(&mut self, target: Decimal, now_ms: i64, is_open_gap: bool) {
        let prev = self.market;
        self.market = target;
        if self.paused.is_some()
            || !matches!(
                self.phase,
                SimPhase::ActiveRound | SimPhase::TrailingTakeProfit
            )
        {
            self.record_drawdown_and_peak();
            return;
        }
        let dir = self.p.config.direction;
        let low = prev.min(target);
        let high = prev.max(target);

        // 1. Check hard STOP_MARKET on segment [low, high] (use gap-open price if candle opened past SL)
        if let Some(sl) = self.sl_price {
            let hit = match dir {
                GridDirection::Long => low <= sl,
                GridDirection::Short => high >= sl,
            };
            if hit {
                let ref_px = if is_open_gap { target } else { prev };
                let stop_fill_price = match dir {
                    GridDirection::Long => ref_px.min(sl),
                    GridDirection::Short => ref_px.max(sl),
                };
                self.market = stop_fill_price;
                self.close_round(stop_fill_price, false, true, now_ms);
                self.market = target;
                self.record_drawdown_and_peak();
                return;
            }
        }

        // 2. If in TrailingTakeProfit, track extreme and check callback
        if self.phase == SimPhase::TrailingTakeProfit {
            let next_extreme = match (self.trailing_extreme, dir) {
                (None, GridDirection::Long) => high,
                (None, GridDirection::Short) => low,
                (Some(ext), GridDirection::Long) => ext.max(high),
                (Some(ext), GridDirection::Short) => ext.min(low),
            };
            self.trailing_extreme = Some(next_extreme);
            if let Some(cb) = self.p.config.trailing_tp_callback_pct {
                let exit_price = compute_trailing_exit_price(next_extreme, dir, cb);
                let triggered = match dir {
                    GridDirection::Long => target <= exit_price || low <= exit_price,
                    GridDirection::Short => target >= exit_price || high >= exit_price,
                };
                if triggered && trailing_callback_triggered(exit_price, next_extreme, dir, cb) {
                    self.close_round(exit_price, false, false, now_ms);
                    self.record_drawdown_and_peak();
                    return;
                }
            }
            self.record_drawdown_and_peak();
            return;
        }

        // 3. In ActiveRound: check trailing TP activation OR fixed TP + safety fills along segment
        if let Some(cb) = self.p.config.trailing_tp_callback_pct {
            if let Some(avg) =
                (self.total_qty > Decimal::ZERO).then(|| self.total_cost_notional / self.total_qty)
            {
                let act_price = compute_take_profit_price(avg, &self.p.config, &self.p.rules);
                let hit = match dir {
                    GridDirection::Long => high >= act_price,
                    GridDirection::Short => low <= act_price,
                };
                if hit && take_profit_activated(act_price, act_price, dir) {
                    self.phase = SimPhase::TrailingTakeProfit;
                    self.active_safeties.clear();
                    let ext = match dir {
                        GridDirection::Long => high,
                        GridDirection::Short => low,
                    };
                    self.trailing_extreme = Some(ext);
                    let exit_price = compute_trailing_exit_price(ext, dir, cb);
                    let retrace_hit = match dir {
                        GridDirection::Long => target <= exit_price,
                        GridDirection::Short => target >= exit_price,
                    };
                    if retrace_hit {
                        self.close_round(exit_price, false, false, now_ms);
                    }
                    self.record_drawdown_and_peak();
                    return;
                }
            }
        }

        // Check safety fills along direction away from entry
        loop {
            let triggered_safety = self
                .active_safeties
                .iter()
                .find(|item| match dir {
                    GridDirection::Long => low <= item.price,
                    GridDirection::Short => high >= item.price,
                })
                .cloned();
            let Some(safety) = triggered_safety else {
                break;
            };
            self.filled_safeties.insert(safety.index);
            let open_side = dir.opening_side();
            let exec_p = self.execute_fill(
                open_side,
                safety.price,
                safety.quantity,
                self.p.config.post_only_safety,
            );
            self.total_cost_notional = self
                .total_cost_notional
                .saturating_add(exec_p.saturating_mul(safety.quantity));
            self.total_qty = self.total_qty.saturating_add(safety.quantity);
            self.refresh_safety_window_and_tp();
        }

        // Check fixed TP
        if self.p.config.trailing_tp_callback_pct.is_none() {
            if let Some(tp) = self.tp_price {
                let hit = match dir {
                    GridDirection::Long => high >= tp,
                    GridDirection::Short => low <= tp,
                };
                if hit {
                    self.close_round(tp, true, false, now_ms);
                }
            }
        }
        self.record_drawdown_and_peak();
    }
}

pub(crate) fn run_martingale_with_curve(
    params: &MartingaleBacktestParams,
    candles: &[Candle],
    max_curve_points: usize,
) -> Result<BacktestRunOutput> {
    run_martingale_with_curve_cancelable(params, candles, max_curve_points, None)
}

pub(crate) fn run_martingale_with_curve_cancelable(
    params: &MartingaleBacktestParams,
    candles: &[Candle],
    max_curve_points: usize,
    cancelled: Option<&AtomicBool>,
) -> Result<BacktestRunOutput> {
    validate_candles_basic(candles, &params.rules)?;
    params.config.validate()?;
    if params.maker_fee_rate < Decimal::ZERO || params.maker_fee_rate >= Decimal::ONE {
        bail!("maker_fee_rate 必须在 [0, 1) 范围内");
    }
    if params.taker_fee_rate < Decimal::ZERO || params.taker_fee_rate >= Decimal::ONE {
        bail!("taker_fee_rate 必须在 [0, 1) 范围内");
    }
    ensure!(
        params.slippage_bps >= Decimal::ZERO && params.slippage_bps <= dec!(500),
        "滑点参数必须在 0-500 bps 之间"
    );
    ensure!(params.capital > Decimal::ZERO, "参考资金必须大于 0");

    let first = candles[0];
    let last = candles[candles.len() - 1];
    let mut sim = MartingaleSim::new(params, first.open)?;
    let rsi_tracker = params
        .config
        .entry_rsi
        .as_ref()
        .map(|cfg| ClosedBarTracker::new(&cfg.interval, candles));
    let trend_ema_tracker = params
        .config
        .trend_ema_filter
        .as_ref()
        .map(|cfg| ClosedBarTracker::new(&cfg.interval, candles));
    let mut notional_sum = Decimal::ZERO;
    let mut previous_time: Option<i64> = None;
    let collect_curve = max_curve_points > 0;
    let mut raw_curve = if collect_curve {
        Vec::with_capacity(candles.len())
    } else {
        Vec::new()
    };

    for (idx, candle) in candles.iter().enumerate() {
        if idx & 255 == 0 && cancelled.is_some_and(|c| c.load(Ordering::Relaxed)) {
            bail!("回测任务已取消或超时");
        }
        let next_time_ms = candles.get(idx + 1).map(|c| c.time_ms);
        sim.sl_triggered_this_candle = false;
        if let Some(previous) = previous_time {
            let periods = candle
                .time_ms
                .div_euclid(FUNDING_PERIOD_MS)
                .saturating_sub(previous.div_euclid(FUNDING_PERIOD_MS));
            if periods > 0 && !sim.size.is_zero() && !params.funding_rate_8h.is_zero() {
                let delta = sim
                    .size
                    .saturating_mul(candle.open)
                    .saturating_mul(params.funding_rate_8h)
                    .saturating_mul(Decimal::from(periods));
                sim.funding = sim.funding.saturating_add(delta);
                sim.round_funding = sim.round_funding.saturating_add(delta);
            }
        }
        previous_time = Some(candle.time_ms);

        // If Idle with no entry filters or active cooldown, enter immediately on candle open.
        if sim.paused.is_none()
            && sim.phase == SimPhase::Idle
            && sim.rsi.is_none()
            && sim.trend_ema.is_none()
            && sim.sl_cooldown_remaining == 0
        {
            sim.open_round(candle.open, candle.time_ms);
        }

        for (step_idx, price) in candle.path().into_iter().enumerate() {
            sim.move_to(price, candle.time_ms, step_idx == 0);
            if sim.paused.is_none()
                && !sim.size.is_zero()
                && params.capital.saturating_add(sim.equity()) <= Decimal::ZERO
            {
                sim.close_round(price, false, true, candle.time_ms);
                sim.paused = Some((candle.time_ms, "回测模拟资金归零（爆仓）".to_string()));
                break;
            }
        }

        // Strict close-bar evaluation of optional RSI & trend EMA filters (no lookahead).
        let rsi_closed = rsi_tracker
            .as_ref()
            .is_some_and(|t| t.closes_on_candle(candle.time_ms, next_time_ms));
        let trend_closed = trend_ema_tracker
            .as_ref()
            .is_some_and(|t| t.closes_on_candle(candle.time_ms, next_time_ms));
        if rsi_closed {
            if let Some(rsi) = sim.rsi.as_mut() {
                sim.rsi_ready_value = rsi.update(candle.close);
            }
        }
        if trend_closed {
            if let Some(ema) = sim.trend_ema.as_mut() {
                sim.trend_ema_ready_value = ema.update(candle.close);
            }
        }
        let cooldown_bar_closed = if trend_ema_tracker.is_some() {
            trend_closed
        } else if rsi_tracker.is_some() {
            rsi_closed
        } else {
            true
        };
        if !sim.sl_triggered_this_candle && cooldown_bar_closed && sim.sl_cooldown_remaining > 0 {
            sim.sl_cooldown_remaining = sim.sl_cooldown_remaining.saturating_sub(1);
        }
        if sim.paused.is_none() && matches!(sim.phase, SimPhase::Idle | SimPhase::WaitingEntry) {
            if sim.entry_allows_open(candle.close) {
                sim.open_round(candle.close, candle.time_ms);
            } else {
                sim.phase = SimPhase::WaitingEntry;
            }
        }

        sim.record_drawdown_and_peak();
        let pos_notional = sim
            .size
            .abs()
            .checked_mul(sim.market)
            .unwrap_or(Decimal::MAX)
            .round_dp(2);
        notional_sum = notional_sum
            .checked_add(pos_notional)
            .unwrap_or(Decimal::MAX);
        if collect_curve {
            let equity = sim.equity();
            let realized_net = sim.net_realized();
            let unrealized = sim.unrealized();
            let raw_dd = sim.peak_equity.saturating_sub(equity).max(Decimal::ZERO);
            let dd_pct = raw_dd
                .checked_div(params.capital)
                .and_then(|v| v.checked_mul(Decimal::ONE_HUNDRED))
                .unwrap_or(Decimal::MAX)
                .round_dp(2);
            raw_curve.push(BacktestCurvePoint {
                time_ms: candle.time_ms,
                price: sim.market,
                net_total: equity.round_dp(4),
                realized_net: realized_net.round_dp(4),
                unrealized_pnl: unrealized.round_dp(4),
                drawdown: raw_dd.round_dp(4),
                drawdown_pct: dd_pct,
                position_notional: pos_notional,
            });
        }
    }

    let (buy_hold_return_pct, buy_hold_max_drawdown_pct) = compute_buy_hold_benchmark(candles);
    let (win_rate, profit_factor) = compute_trade_metrics(
        sim.winning_rounds,
        sim.rounds_completed,
        sim.gross_profit,
        sim.gross_loss,
    );
    let net_realized = sim.net_realized();
    let unrealized = sim.unrealized();
    let net_total = net_realized.saturating_add(unrealized);
    let return_pct = net_total
        .checked_div(params.capital)
        .map(|v| v.saturating_mul(Decimal::ONE_HUNDRED))
        .unwrap_or(Decimal::ZERO)
        .round_dp(2);
    let max_drawdown_pct = sim
        .max_drawdown
        .checked_div(params.capital)
        .and_then(|v| v.checked_mul(Decimal::ONE_HUNDRED))
        .unwrap_or(Decimal::MAX)
        .round_dp(2);
    let avg_position_notional = notional_sum
        .checked_div(Decimal::from(candles.len()))
        .unwrap_or(Decimal::ZERO)
        .round_dp(2);

    let total_fees = sim.fees().round_dp(4);
    let paused_at_ms = sim.paused.as_ref().map(|(t, _)| *t);
    let pause_reason = sim.paused.map(|(_, r)| r);
    let curve = downsample_curve(raw_curve, max_curve_points, paused_at_ms);

    let report = BacktestReport {
        candles: candles.len(),
        fills: sim.fills,
        buys: sim.buys,
        sells: sim.sells,
        realized_pnl: sim.realized.round_dp(4),
        fees: total_fees,
        funding: sim.funding.round_dp(4),
        net_realized: net_realized.round_dp(4),
        unrealized_pnl: unrealized.round_dp(4),
        net_total: net_total.round_dp(4),
        return_pct,
        max_drawdown: sim.max_drawdown.round_dp(4),
        max_drawdown_pct,
        peak_position_notional: sim.peak_notional.round_dp(2),
        avg_position_notional,
        final_position: sim.size,
        final_entry_price: sim.entry.round_dp(4),
        final_price: sim.market,
        paused_at_ms,
        pause_reason,
        win_rate,
        profit_factor,
        rounds_or_trades: sim.rounds_completed,
        stop_loss_hits: sim.stop_loss_hits,
        total_maker_fees: sim.maker_fees.round_dp(4),
        total_taker_fees: sim.taker_fees.round_dp(4),
        buy_hold_return_pct,
        buy_hold_max_drawdown_pct,
    };

    Ok(BacktestRunOutput {
        start_ms: first.time_ms,
        end_ms: last.time_ms,
        report,
        curve,
    })
}

#[cfg(test)]
pub(crate) fn sweep_martingale(
    base: &MartingaleBacktestParams,
    input: &MartingaleSweepInput,
    candles: &[Candle],
) -> Result<Vec<MartingaleSweepRow>> {
    sweep_martingale_cancelable(base, input, candles, None)
}

pub(crate) fn sweep_martingale_cancelable(
    base: &MartingaleBacktestParams,
    input: &MartingaleSweepInput,
    candles: &[Candle],
    cancelled: Option<&AtomicBool>,
) -> Result<Vec<MartingaleSweepRow>> {
    ensure!(
        !input.price_deviation_pct.is_empty()
            && !input.step_scale.is_empty()
            && !input.volume_scale.is_empty()
            && !input.take_profit_pct.is_empty(),
        "马丁参数扫描每项至少需要一个值"
    );
    let total = input
        .price_deviation_pct
        .len()
        .checked_mul(input.step_scale.len())
        .and_then(|n| n.checked_mul(input.volume_scale.len()))
        .and_then(|n| n.checked_mul(input.take_profit_pct.len()))
        .ok_or_else(|| anyhow::anyhow!("参数组合数量溢出，超过上限 {MAX_SWEEP_COMBINATIONS}"))?;
    ensure!(
        total <= MAX_SWEEP_COMBINATIONS,
        "马丁参数扫描共 {total} 组，超过上限 {MAX_SWEEP_COMBINATIONS}"
    );
    let mut rows = Vec::with_capacity(total);
    for &dev in &input.price_deviation_pct {
        for &step in &input.step_scale {
            for &vol in &input.volume_scale {
                for &tp in &input.take_profit_pct {
                    if cancelled.is_some_and(|c| c.load(Ordering::Relaxed)) {
                        bail!("回测任务已取消或超时");
                    }
                    let mut params = base.clone();
                    params.config.price_deviation_pct = dev;
                    params.config.step_scale = step;
                    params.config.volume_scale = vol;
                    params.config.take_profit_pct = tp;
                    let out = run_martingale_with_curve_cancelable(&params, candles, 0, cancelled)
                        .with_context(|| {
                            format!(
                                "偏离 {dev}% / 间距倍数 {step} / 倍投 {vol} / 止盈 {tp}% 扫描失败"
                            )
                        })?;
                    rows.push(MartingaleSweepRow {
                        price_deviation_pct: dev,
                        step_scale: step,
                        volume_scale: vol,
                        take_profit_pct: tp,
                        report: out.report,
                    });
                }
            }
        }
    }
    rows.sort_by_key(|row| std::cmp::Reverse(row.report.net_total));
    Ok(rows)
}
