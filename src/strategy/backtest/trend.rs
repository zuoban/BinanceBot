use super::{
    compute_buy_hold_benchmark, compute_trade_metrics, downsample_curve, validate_candles_basic,
    BacktestCurvePoint, BacktestReport, BacktestRunOutput, Candle, FUNDING_PERIOD_MS,
};
use crate::config::{TrendConfig, TrendTemplateConfig};
use crate::strategy::precision::SymbolRules;
use crate::strategy::trend::signals::{
    compute_entry_quantity, compute_initial_stop_price, compute_supertrend_band_stop_candidate,
    compute_trailing_stop_price, should_move_stop_loss, trailing_stop_breached, TrendSignalAction,
    TrendSignalEvaluator,
};
use crate::types::{
    apply_fill_to_position, GridDirection, KlineBar, OrderSide, TrendPositionState,
};
use anyhow::{bail, ensure, Context, Result};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) const MAX_TREND_SWEEP_COMBINATIONS: usize = 24;

#[derive(Debug, Clone)]
pub(crate) struct TrendBacktestParams {
    pub(crate) config: TrendConfig,
    pub(crate) rules: SymbolRules,
    pub(crate) taker_fee_rate: Decimal,
    pub(crate) slippage_bps: Decimal,
    pub(crate) funding_rate_8h: Decimal,
    pub(crate) capital: Decimal,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct TrendSweepInput {
    #[serde(default)]
    pub(crate) primary_periods: Vec<usize>,
    #[serde(default)]
    pub(crate) secondary_params: Vec<Decimal>,
    #[serde(default)]
    pub(crate) stop_atr_mults: Vec<Decimal>,
    #[serde(default)]
    pub(crate) trailing_atr_mults: Vec<Decimal>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct TrendSweepRow {
    pub(crate) primary_period: usize,
    pub(crate) secondary_param: Decimal,
    pub(crate) stop_atr_mult: Option<Decimal>,
    pub(crate) trailing_atr_mult: Option<Decimal>,
    pub(crate) report: BacktestReport,
}

struct TrendSim<'a> {
    p: &'a TrendBacktestParams,
    evaluator: TrendSignalEvaluator,
    position_state: TrendPositionState,
    size: Decimal,
    entry: Decimal,
    entry_atr: Option<Decimal>,
    current_sl: Option<Decimal>,
    trailing_stop: Option<Decimal>,
    extreme_price: Option<Decimal>,
    paused: Option<(i64, String)>,
    cooldown_remaining: usize,
    trade_realized: Decimal,
    trade_fees: Decimal,
    trade_funding: Decimal,
    market: Decimal,
    realized: Decimal,
    taker_fees: Decimal,
    funding: Decimal,
    fills: u64,
    buys: u64,
    sells: u64,
    trades_completed: u64,
    winning_trades: u64,
    stop_loss_hits: u64,
    gross_profit: Decimal,
    gross_loss: Decimal,
    peak_equity: Decimal,
    max_drawdown: Decimal,
    peak_notional: Decimal,
}

impl<'a> TrendSim<'a> {
    fn new(p: &'a TrendBacktestParams, start_price: Decimal) -> Result<Self> {
        let evaluator = TrendSignalEvaluator::new(p.config.clone())?;
        Ok(Self {
            p,
            evaluator,
            position_state: TrendPositionState::Flat,
            size: Decimal::ZERO,
            entry: Decimal::ZERO,
            entry_atr: None,
            current_sl: None,
            trailing_stop: None,
            extreme_price: None,
            paused: None,
            cooldown_remaining: 0,
            trade_realized: Decimal::ZERO,
            trade_fees: Decimal::ZERO,
            trade_funding: Decimal::ZERO,
            market: start_price,
            realized: Decimal::ZERO,
            taker_fees: Decimal::ZERO,
            funding: Decimal::ZERO,
            fills: 0,
            buys: 0,
            sells: 0,
            trades_completed: 0,
            winning_trades: 0,
            stop_loss_hits: 0,
            gross_profit: Decimal::ZERO,
            gross_loss: Decimal::ZERO,
            peak_equity: Decimal::ZERO,
            max_drawdown: Decimal::ZERO,
            peak_notional: Decimal::ZERO,
        })
    }

    fn unrealized(&self) -> Decimal {
        if self.size.is_zero() || self.entry <= Decimal::ZERO {
            Decimal::ZERO
        } else {
            self.size.saturating_mul(self.market - self.entry)
        }
    }

    fn net_realized(&self) -> Decimal {
        self.realized
            .saturating_sub(self.taker_fees)
            .saturating_sub(self.funding)
    }

    fn equity(&self) -> Decimal {
        self.net_realized().saturating_add(self.unrealized())
    }

    fn record_drawdown_and_peak(&mut self) {
        let equity = self.equity();
        if equity > self.peak_equity {
            self.peak_equity = equity;
        }
        let dd = self.peak_equity.saturating_sub(equity);
        if dd > self.max_drawdown {
            self.max_drawdown = dd;
        }
        let notional = self.size.abs().saturating_mul(self.market);
        if notional > self.peak_notional {
            self.peak_notional = notional;
        }
    }

    fn apply_slippage(&self, side: OrderSide, price: Decimal) -> Decimal {
        if self.p.slippage_bps.is_zero() {
            return price;
        }
        let slip = self.p.slippage_bps / dec!(10_000);
        match side {
            OrderSide::Buy => price * (Decimal::ONE + slip),
            OrderSide::Sell => (price * (Decimal::ONE - slip)).max(self.p.rules.tick_size),
        }
    }

    fn execute_fill(&mut self, side: OrderSide, raw_price: Decimal, qty: Decimal) -> Decimal {
        let exec_price = self.apply_slippage(side, raw_price);
        let (new_size, new_entry, realized_delta) =
            apply_fill_to_position(self.size, self.entry, side, exec_price, qty);
        self.size = new_size;
        self.entry = new_entry;
        self.realized = self.realized.saturating_add(realized_delta);
        self.trade_realized = self.trade_realized.saturating_add(realized_delta);

        let notional = exec_price.saturating_mul(qty);
        let fee = notional.saturating_mul(self.p.taker_fee_rate);
        self.taker_fees = self.taker_fees.saturating_add(fee);
        self.trade_fees = self.trade_fees.saturating_add(fee);
        self.fills = self.fills.saturating_add(1);
        match side {
            OrderSide::Buy => self.buys = self.buys.saturating_add(1),
            OrderSide::Sell => self.sells = self.sells.saturating_add(1),
        }
        exec_price
    }

    fn open_position(&mut self, dir: GridDirection, raw_price: Decimal) {
        let sizing_atr = self.evaluator.snapshot.sizing_atr;
        let atr = self.evaluator.snapshot.atr;
        let supertrend = self.evaluator.snapshot.supertrend;
        let Some(qty) =
            compute_entry_quantity(raw_price, sizing_atr, &self.p.config, &self.p.rules)
        else {
            return;
        };
        let side = match dir {
            GridDirection::Long => OrderSide::Buy,
            GridDirection::Short => OrderSide::Sell,
        };
        let exec_price = self.execute_fill(side, raw_price, qty);
        self.position_state = match dir {
            GridDirection::Long => TrendPositionState::Long,
            GridDirection::Short => TrendPositionState::Short,
        };
        self.entry_atr = atr;
        self.extreme_price = Some(exec_price);
        self.trailing_stop = None;
        self.current_sl = compute_initial_stop_price(
            self.position_state,
            exec_price,
            atr,
            supertrend,
            &self.p.config,
            &self.p.rules,
        );
    }

    fn close_position(&mut self, raw_price: Decimal, is_stop_loss: bool) {
        let qty = self.size.abs();
        if qty <= Decimal::ZERO {
            self.position_state = TrendPositionState::Flat;
            self.entry_atr = None;
            self.current_sl = None;
            self.trailing_stop = None;
            self.extreme_price = None;
            return;
        }
        let close_side = match self.position_state {
            TrendPositionState::Long => OrderSide::Sell,
            TrendPositionState::Short => OrderSide::Buy,
            TrendPositionState::Flat => {
                if self.size > Decimal::ZERO {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                }
            }
        };
        self.execute_fill(close_side, raw_price, qty);

        let trade_net = self
            .trade_realized
            .saturating_sub(self.trade_fees)
            .saturating_sub(self.trade_funding);
        self.trades_completed = self.trades_completed.saturating_add(1);
        if trade_net > Decimal::ZERO {
            self.winning_trades = self.winning_trades.saturating_add(1);
            self.gross_profit = self.gross_profit.saturating_add(trade_net);
        } else if trade_net < Decimal::ZERO {
            self.gross_loss = self.gross_loss.saturating_add(trade_net.abs());
        }
        if is_stop_loss {
            self.stop_loss_hits = self.stop_loss_hits.saturating_add(1);
        }

        self.position_state = TrendPositionState::Flat;
        self.size = Decimal::ZERO;
        self.entry = Decimal::ZERO;
        self.entry_atr = None;
        self.current_sl = None;
        self.trailing_stop = None;
        self.extreme_price = None;
        self.trade_realized = Decimal::ZERO;
        self.trade_fees = Decimal::ZERO;
        self.trade_funding = Decimal::ZERO;
    }

    fn move_to_intraday(&mut self, price: Decimal, is_open_gap: bool) {
        let prev = self.market;
        self.market = price;
        if self.position_state == TrendPositionState::Flat || self.size.is_zero() {
            return;
        }

        // Resolve the tighter active stop between hard SL and trailing stop so that trailing
        // exits are never double-counted as hard stop-loss hits even after STOP_MARKET moves up.
        let effective_stop = match (self.current_sl, self.trailing_stop, self.position_state) {
            (Some(sl), Some(tr), TrendPositionState::Long) => {
                if tr >= sl {
                    Some((tr, true))
                } else {
                    Some((sl, false))
                }
            }
            (Some(sl), Some(tr), TrendPositionState::Short) => {
                if tr <= sl {
                    Some((tr, true))
                } else {
                    Some((sl, false))
                }
            }
            (None, Some(tr), _) => Some((tr, true)),
            (Some(sl), None, _) => Some((sl, false)),
            _ => None,
        };

        if let Some((stop_px, is_trailing)) = effective_stop {
            if trailing_stop_breached(self.position_state, price, stop_px) {
                let ref_px = if is_open_gap { price } else { prev };
                let stop_fill = match self.position_state {
                    TrendPositionState::Long => ref_px.min(stop_px),
                    TrendPositionState::Short => ref_px.max(stop_px),
                    TrendPositionState::Flat => stop_px,
                };
                self.close_position(stop_fill, !is_trailing);
                if let TrendTemplateConfig::DualEma { cooldown_bars, .. } = &self.p.config.template
                {
                    self.cooldown_remaining = *cooldown_bars;
                }
                return;
            }
        }

        let new_extreme = match (self.position_state, self.extreme_price) {
            (TrendPositionState::Long, Some(prev)) => prev.max(price),
            (TrendPositionState::Long, None) => price,
            (TrendPositionState::Short, Some(prev)) => prev.min(price),
            (TrendPositionState::Short, None) => price,
            (TrendPositionState::Flat, _) => return,
        };
        self.extreme_price = Some(new_extreme);

        let atr = self.entry_atr.or(self.evaluator.snapshot.atr);
        if let Some(candidate) = compute_trailing_stop_price(
            self.position_state,
            self.entry,
            new_extreme,
            atr,
            &self.p.config,
            &self.p.rules,
        ) {
            let tightened = match (self.position_state, self.trailing_stop) {
                (TrendPositionState::Long, Some(prev_tr)) => prev_tr.max(candidate),
                (TrendPositionState::Short, Some(prev_tr)) => prev_tr.min(candidate),
                _ => candidate,
            };
            self.trailing_stop = Some(tightened);
            if should_move_stop_loss(
                self.position_state,
                self.current_sl,
                tightened,
                atr,
                self.p.config.sl_update_debounce_pct,
            ) {
                self.current_sl = Some(tightened);
            }
        }
    }

    fn on_bar_close(&mut self, candle: &Candle) {
        self.market = candle.close;
        let bar = KlineBar {
            open_time_ms: candle.time_ms,
            close_time_ms: candle.time_ms,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: Decimal::ZERO,
            is_closed: true,
        };
        let action = self.evaluator.push_bar_and_evaluate(
            &bar,
            self.position_state,
            &mut self.cooldown_remaining,
        );
        match action {
            TrendSignalAction::Hold => {
                if self.position_state != TrendPositionState::Flat {
                    if let Some(band_sl) = compute_supertrend_band_stop_candidate(
                        self.position_state,
                        candle.close,
                        self.evaluator.snapshot.supertrend,
                        self.evaluator.snapshot.supertrend_dir.as_deref(),
                        &self.p.config,
                        &self.p.rules,
                    ) {
                        let candidate = match (self.position_state, self.trailing_stop) {
                            (TrendPositionState::Long, Some(tr)) => tr.max(band_sl),
                            (TrendPositionState::Short, Some(tr)) => tr.min(band_sl),
                            _ => band_sl,
                        };
                        let atr = self.entry_atr.or(self.evaluator.snapshot.atr);
                        if should_move_stop_loss(
                            self.position_state,
                            self.current_sl,
                            candidate,
                            atr,
                            self.p.config.sl_update_debounce_pct,
                        ) {
                            self.current_sl = Some(candidate);
                            let in_profit = match self.position_state {
                                TrendPositionState::Long => candidate >= self.entry,
                                TrendPositionState::Short => candidate <= self.entry,
                                TrendPositionState::Flat => false,
                            };
                            if in_profit {
                                self.trailing_stop =
                                    Some(match (self.position_state, self.trailing_stop) {
                                        (TrendPositionState::Long, Some(prev_tr)) => {
                                            prev_tr.max(candidate)
                                        }
                                        (TrendPositionState::Short, Some(prev_tr)) => {
                                            prev_tr.min(candidate)
                                        }
                                        _ => candidate,
                                    });
                            }
                        }
                    }
                }
            }
            TrendSignalAction::Enter { direction, .. } => {
                if self.position_state == TrendPositionState::Flat {
                    self.open_position(direction, candle.close);
                }
            }
            TrendSignalAction::Exit { .. } => {
                if self.position_state != TrendPositionState::Flat {
                    self.close_position(candle.close, false);
                }
            }
            TrendSignalAction::ReverseFlip { to, .. } => {
                if self.position_state != TrendPositionState::Flat {
                    self.close_position(candle.close, false);
                }
                if self.position_state == TrendPositionState::Flat {
                    self.open_position(to, candle.close);
                }
            }
        }
    }
}

pub(crate) fn run_trend_with_curve(
    params: &TrendBacktestParams,
    candles: &[Candle],
    max_curve_points: usize,
) -> Result<BacktestRunOutput> {
    run_trend_with_curve_cancelable(params, candles, max_curve_points, None)
}

pub(crate) fn run_trend_with_curve_cancelable(
    params: &TrendBacktestParams,
    candles: &[Candle],
    max_curve_points: usize,
    cancelled: Option<&AtomicBool>,
) -> Result<BacktestRunOutput> {
    validate_candles_basic(candles, &params.rules)?;
    params.config.validate()?;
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
    let mut sim = TrendSim::new(params, first.open)?;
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
                sim.trade_funding = sim.trade_funding.saturating_add(delta);
            }
        }
        previous_time = Some(candle.time_ms);

        if sim.paused.is_none() {
            for (step_idx, price) in candle.path().into_iter().enumerate() {
                sim.move_to_intraday(price, step_idx == 0);
                if !sim.size.is_zero()
                    && params.capital.saturating_add(sim.equity()) <= Decimal::ZERO
                {
                    sim.close_position(price, true);
                    sim.paused = Some((candle.time_ms, "回测模拟资金归零（爆仓）".to_string()));
                    break;
                }
            }
            if sim.paused.is_none() {
                sim.on_bar_close(candle);
            }
        } else {
            sim.market = candle.close;
        }
        sim.record_drawdown_and_peak();

        let position_notional = sim
            .size
            .abs()
            .checked_mul(sim.market)
            .unwrap_or(Decimal::MAX)
            .round_dp(2);
        notional_sum = notional_sum
            .checked_add(position_notional)
            .unwrap_or(Decimal::MAX);
        if collect_curve {
            let equity = sim.equity();
            let raw_dd = sim.peak_equity.saturating_sub(equity).max(Decimal::ZERO);
            let drawdown_pct = raw_dd
                .checked_div(params.capital)
                .and_then(|v| v.checked_mul(Decimal::ONE_HUNDRED))
                .unwrap_or(Decimal::MAX)
                .round_dp(2);
            raw_curve.push(BacktestCurvePoint {
                time_ms: candle.time_ms,
                price: sim.market,
                net_total: equity.round_dp(4),
                realized_net: sim.net_realized().round_dp(4),
                unrealized_pnl: sim.unrealized().round_dp(4),
                drawdown: raw_dd.round_dp(4),
                drawdown_pct,
                position_notional,
            });
        }
    }

    let net_realized = sim.net_realized();
    let unrealized = sim.unrealized();
    let net_total = net_realized.saturating_add(unrealized);
    let return_pct = net_total
        .checked_div(params.capital)
        .map(|v| v.saturating_mul(Decimal::ONE_HUNDRED))
        .unwrap_or(if net_total.is_sign_negative() {
            Decimal::MIN
        } else {
            Decimal::MAX
        })
        .round_dp(2);
    let max_drawdown_pct = sim
        .max_drawdown
        .checked_div(params.capital)
        .and_then(|v| v.checked_mul(Decimal::ONE_HUNDRED))
        .unwrap_or(Decimal::MAX)
        .round_dp(2);
    let avg_position_notional = notional_sum
        .checked_div(Decimal::from(candles.len()))
        .unwrap_or(Decimal::MAX)
        .round_dp(2);
    let (win_rate, profit_factor) = compute_trade_metrics(
        sim.winning_trades,
        sim.trades_completed,
        sim.gross_profit,
        sim.gross_loss,
    );
    let (buy_hold_return_pct, buy_hold_max_drawdown_pct) = compute_buy_hold_benchmark(candles);
    let paused_at_ms = sim.paused.as_ref().map(|(t, _)| *t);
    let pause_reason = sim.paused.map(|(_, r)| r);
    let curve = downsample_curve(raw_curve, max_curve_points, paused_at_ms);
    let total_fees = sim.taker_fees.round_dp(4);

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
        rounds_or_trades: sim.trades_completed,
        stop_loss_hits: sim.stop_loss_hits,
        total_maker_fees: Decimal::ZERO,
        total_taker_fees: total_fees,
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

fn default_template_sweep_axes(template: &TrendTemplateConfig) -> (usize, Decimal) {
    match template {
        TrendTemplateConfig::Donchian {
            entry_period,
            exit_period,
            ..
        } => (*entry_period, Decimal::from(*exit_period)),
        TrendTemplateConfig::DualEma {
            fast_period,
            slow_period,
            ..
        } => (*fast_period, Decimal::from(*slow_period)),
        TrendTemplateConfig::Supertrend {
            atr_period,
            multiplier,
            ..
        } => (*atr_period, *multiplier),
    }
}

fn apply_template_sweep_axes(
    template: &mut TrendTemplateConfig,
    primary: usize,
    secondary: Decimal,
) -> Result<()> {
    match template {
        TrendTemplateConfig::Donchian {
            entry_period,
            exit_period,
            ..
        } => {
            ensure!(
                secondary.fract().is_zero() && secondary > Decimal::ZERO,
                "唐奇安次参数（离场周期）必须为正整数，收到 {secondary}"
            );
            let exit_u = secondary
                .to_usize()
                .ok_or_else(|| anyhow::anyhow!("唐奇安离场周期 {secondary} 超出范围"))?;
            *entry_period = primary;
            *exit_period = exit_u;
        }
        TrendTemplateConfig::DualEma {
            fast_period,
            slow_period,
            ..
        } => {
            ensure!(
                secondary.fract().is_zero() && secondary > Decimal::ZERO,
                "双均线次参数（慢线周期）必须为正整数，收到 {secondary}"
            );
            let slow_u = secondary
                .to_usize()
                .ok_or_else(|| anyhow::anyhow!("双均线慢线周期 {secondary} 超出范围"))?;
            *fast_period = primary;
            *slow_period = slow_u;
        }
        TrendTemplateConfig::Supertrend {
            atr_period,
            multiplier,
            ..
        } => {
            *atr_period = primary;
            *multiplier = secondary;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn sweep_trend(
    base: &TrendBacktestParams,
    input: &TrendSweepInput,
    candles: &[Candle],
) -> Result<Vec<TrendSweepRow>> {
    sweep_trend_cancelable(base, input, candles, None)
}

pub(crate) fn sweep_trend_cancelable(
    base: &TrendBacktestParams,
    input: &TrendSweepInput,
    candles: &[Candle],
    cancelled: Option<&AtomicBool>,
) -> Result<Vec<TrendSweepRow>> {
    let (default_primary, default_secondary) = default_template_sweep_axes(&base.config.template);
    let primaries: Vec<usize> = if input.primary_periods.is_empty() {
        vec![default_primary]
    } else {
        input.primary_periods.clone()
    };
    let secondaries: Vec<Decimal> = if input.secondary_params.is_empty() {
        vec![default_secondary]
    } else {
        input.secondary_params.clone()
    };
    let stop_mults: Vec<Option<Decimal>> = if input.stop_atr_mults.is_empty() {
        vec![base.config.stop_atr_mult]
    } else {
        input
            .stop_atr_mults
            .iter()
            .map(|&v| if v > Decimal::ZERO { Some(v) } else { None })
            .collect()
    };
    let trailing_mults: Vec<Option<Decimal>> = if input.trailing_atr_mults.is_empty() {
        vec![base.config.trailing_atr_mult]
    } else {
        input
            .trailing_atr_mults
            .iter()
            .map(|&v| if v > Decimal::ZERO { Some(v) } else { None })
            .collect()
    };

    let total = primaries
        .len()
        .checked_mul(secondaries.len())
        .and_then(|n| n.checked_mul(stop_mults.len()))
        .and_then(|n| n.checked_mul(trailing_mults.len()))
        .ok_or_else(|| {
            anyhow::anyhow!("CTA 参数扫描组合数量溢出，超过上限 {MAX_TREND_SWEEP_COMBINATIONS}")
        })?;
    ensure!(
        total > 0 && total <= MAX_TREND_SWEEP_COMBINATIONS,
        "CTA 参数扫描共 {total} 组，超过上限 {MAX_TREND_SWEEP_COMBINATIONS}"
    );

    let mut rows = Vec::with_capacity(total);
    for &primary_period in &primaries {
        for &secondary_param in &secondaries {
            for &stop_atr_mult in &stop_mults {
                for &trailing_atr_mult in &trailing_mults {
                    if cancelled.is_some_and(|c| c.load(Ordering::Relaxed)) {
                        bail!("回测任务已取消或超时");
                    }
                    let mut params = base.clone();
                    apply_template_sweep_axes(
                        &mut params.config.template,
                        primary_period,
                        secondary_param,
                    )?;
                    params.config.stop_atr_mult = stop_atr_mult;
                    params.config.trailing_atr_mult = trailing_atr_mult;
                    let out =
                        run_trend_with_curve_cancelable(&params, candles, 0, cancelled)
                            .with_context(|| {
                        format!(
                            "主参数 {primary_period} / 次参数 {secondary_param} / 止损ATR {:?} / 跟踪ATR {:?} 扫描失败",
                            stop_atr_mult, trailing_atr_mult
                        )
                    })?;
                    rows.push(TrendSweepRow {
                        primary_period,
                        secondary_param,
                        stop_atr_mult,
                        trailing_atr_mult,
                        report: out.report,
                    });
                }
            }
        }
    }
    rows.sort_by_key(|row| std::cmp::Reverse(row.report.net_total));
    Ok(rows)
}
