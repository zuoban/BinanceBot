use crate::config::{
    SupertrendStopMode, TrendConfig, TrendDirectionMode, TrendSizingMode, TrendTemplateConfig,
};
use crate::strategy::indicators::{Adx, Atr, DonchianChannel, Ema, Supertrend, TrendDir};
use crate::strategy::precision::SymbolRules;
use crate::types::{GridDirection, KlineBar, TrendPositionState};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TrendIndicatorSnapshot {
    pub(crate) atr: Option<Decimal>,
    pub(crate) sizing_atr: Option<Decimal>,
    #[serde(default)]
    pub(crate) adx: Option<Decimal>,
    pub(crate) fast_ema: Option<Decimal>,
    pub(crate) slow_ema: Option<Decimal>,
    pub(crate) donchian_high: Option<Decimal>,
    pub(crate) donchian_low: Option<Decimal>,
    pub(crate) supertrend: Option<Decimal>,
    pub(crate) supertrend_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TrendSignalAction {
    Hold,
    Enter {
        direction: GridDirection,
        reason: String,
    },
    Exit {
        reason: String,
    },
    ReverseFlip {
        to: GridDirection,
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmaRelation {
    Above,
    Below,
}

enum TemplateEngine {
    Donchian {
        entry_ch: DonchianChannel,
        exit_ch: DonchianChannel,
        filter_ema: Option<Ema>,
        entry_period: usize,
        exit_period: usize,
    },
    DualEma {
        fast: Ema,
        slow: Ema,
        min_spread_pct: Decimal,
        cooldown_bars: usize,
        prev_rel: Option<EmaRelation>,
        pending_cross: Option<GridDirection>,
    },
    Supertrend {
        st: Supertrend,
        prev_dir: Option<TrendDir>,
    },
}

pub(crate) struct TrendSignalEvaluator {
    config: TrendConfig,
    atr: Atr,
    sizing_atr: Option<Atr>,
    adx: Option<Adx>,
    template: TemplateEngine,
    pub(crate) snapshot: TrendIndicatorSnapshot,
}

impl TrendSignalEvaluator {
    pub(crate) fn new(config: TrendConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let atr = Atr::new(config.atr_period)?;
        let sizing_atr = match config.sizing {
            TrendSizingMode::FixedRiskAtr { atr_period, .. } => Some(Atr::new(atr_period)?),
            TrendSizingMode::FixedNotional { .. } => None,
        };
        let adx = config
            .adx_filter
            .as_ref()
            .map(|f| Adx::new(f.period))
            .transpose()?;
        let template = match &config.template {
            TrendTemplateConfig::Donchian {
                entry_period,
                exit_period,
                filter_ema_period,
            } => TemplateEngine::Donchian {
                entry_ch: DonchianChannel::new(*entry_period)?,
                exit_ch: DonchianChannel::new(*exit_period)?,
                filter_ema: filter_ema_period.map(Ema::new).transpose()?,
                entry_period: *entry_period,
                exit_period: *exit_period,
            },
            TrendTemplateConfig::DualEma {
                fast_period,
                slow_period,
                min_spread_pct,
                cooldown_bars,
            } => TemplateEngine::DualEma {
                fast: Ema::new(*fast_period)?,
                slow: Ema::new(*slow_period)?,
                min_spread_pct: *min_spread_pct,
                cooldown_bars: *cooldown_bars,
                prev_rel: None,
                pending_cross: None,
            },
            TrendTemplateConfig::Supertrend {
                atr_period,
                multiplier,
                ..
            } => TemplateEngine::Supertrend {
                st: Supertrend::new(*atr_period, *multiplier)?,
                prev_dir: None,
            },
        };
        Ok(Self {
            config,
            atr,
            sizing_atr,
            adx,
            template,
            snapshot: TrendIndicatorSnapshot::default(),
        })
    }

    pub(crate) fn update_live_config(&mut self, config: TrendConfig) {
        if self.config.atr_period != config.atr_period {
            if let Ok(next_atr) = Atr::new(config.atr_period) {
                self.atr = next_atr;
                self.snapshot.atr = None;
            }
        }
        let prev_sizing_atr = match &self.config.sizing {
            TrendSizingMode::FixedRiskAtr { atr_period, .. } => Some(*atr_period),
            TrendSizingMode::FixedNotional { .. } => None,
        };
        let next_sizing_atr = match &config.sizing {
            TrendSizingMode::FixedRiskAtr { atr_period, .. } => Some(*atr_period),
            TrendSizingMode::FixedNotional { .. } => None,
        };
        if prev_sizing_atr != next_sizing_atr || self.config.atr_period != config.atr_period {
            self.sizing_atr = next_sizing_atr
                .filter(|p| *p != config.atr_period)
                .and_then(|p| Atr::new(p).ok());
            self.snapshot.sizing_atr = self.snapshot.atr;
        }
        let prev_period = self.config.adx_filter.as_ref().map(|f| f.period);
        let next_period = config.adx_filter.as_ref().map(|f| f.period);
        if prev_period != next_period {
            self.adx = config
                .adx_filter
                .as_ref()
                .and_then(|f| Adx::new(f.period).ok());
            if self.adx.is_none() {
                self.snapshot.adx = None;
            }
        }
        self.config = config;
    }

    pub(crate) fn push_bar_and_evaluate(
        &mut self,
        bar: &KlineBar,
        position_state: TrendPositionState,
        cooldown_remaining: &mut usize,
    ) -> TrendSignalAction {
        let atr_val = self.atr.update(bar.high, bar.low, bar.close);
        self.snapshot.atr = atr_val;
        if let Some(sa) = &mut self.sizing_atr {
            self.snapshot.sizing_atr = sa.update(bar.high, bar.low, bar.close);
        } else {
            self.snapshot.sizing_atr = atr_val;
        }
        let adx_val = self
            .adx
            .as_mut()
            .and_then(|a| a.update(bar.high, bar.low, bar.close));
        self.snapshot.adx = adx_val;

        let desired = match &mut self.template {
            TemplateEngine::Donchian {
                entry_ch,
                exit_ch,
                filter_ema,
                entry_period,
                exit_period,
            } => {
                // Evaluate against prior bars before pushing current bar to avoid lookahead bias.
                let prev_entry = entry_ch.previous_channel();
                let prev_exit = exit_ch.previous_channel();
                let cur_entry = entry_ch.update(bar.high, bar.low);
                let _ = exit_ch.update(bar.high, bar.low);
                let ema_val = filter_ema.as_mut().and_then(|e| e.update(bar.close));
                self.snapshot.donchian_high = cur_entry.map(|c| c.upper);
                self.snapshot.donchian_low = cur_entry.map(|c| c.lower);
                self.snapshot.fast_ema = ema_val;

                let mut out: Option<(Option<GridDirection>, bool, String)> = None;
                if let Some(entry_val) = prev_entry {
                    let long_filter = ema_val.is_none_or(|ema| bar.close >= ema);
                    let short_filter = ema_val.is_none_or(|ema| bar.close <= ema);
                    if bar.close > entry_val.upper && long_filter {
                        out = Some((
                            Some(GridDirection::Long),
                            false,
                            format!(
                                "收盘价 {} 突破唐奇安 {} 周期上轨 {}",
                                bar.close.normalize(),
                                entry_period,
                                entry_val.upper.normalize()
                            ),
                        ));
                    } else if bar.close < entry_val.lower && short_filter {
                        out = Some((
                            Some(GridDirection::Short),
                            false,
                            format!(
                                "收盘价 {} 跌破唐奇安 {} 周期下轨 {}",
                                bar.close.normalize(),
                                entry_period,
                                entry_val.lower.normalize()
                            ),
                        ));
                    }
                }
                if out.is_none() {
                    if let Some(exit_val) = prev_exit {
                        if position_state == TrendPositionState::Long && bar.close < exit_val.lower
                        {
                            out = Some((
                                None,
                                true,
                                format!(
                                    "收盘价 {} 跌破唐奇安 {} 周期离场下轨 {}",
                                    bar.close.normalize(),
                                    exit_period,
                                    exit_val.lower.normalize()
                                ),
                            ));
                        } else if position_state == TrendPositionState::Short
                            && bar.close > exit_val.upper
                        {
                            out = Some((
                                None,
                                true,
                                format!(
                                    "收盘价 {} 突破唐奇安 {} 周期离场上轨 {}",
                                    bar.close.normalize(),
                                    exit_period,
                                    exit_val.upper.normalize()
                                ),
                            ));
                        }
                    }
                }
                out
            }
            TemplateEngine::DualEma {
                fast,
                slow,
                min_spread_pct,
                cooldown_bars,
                prev_rel,
                pending_cross,
            } => {
                let fast_val = fast.update(bar.close);
                let slow_val = slow.update(bar.close);
                self.snapshot.fast_ema = fast_val;
                self.snapshot.slow_ema = slow_val;

                if let (Some(f), Some(s)) = (fast_val, slow_val) {
                    let spread_pct = if s > Decimal::ZERO {
                        (f - s).abs() * dec!(100) / s
                    } else {
                        Decimal::ZERO
                    };
                    let rel = if f >= s {
                        EmaRelation::Above
                    } else {
                        EmaRelation::Below
                    };
                    let crossed_up = *prev_rel == Some(EmaRelation::Below) && f > s;
                    let crossed_down = *prev_rel == Some(EmaRelation::Above) && f < s;
                    *prev_rel = Some(rel);

                    if crossed_up {
                        *pending_cross = Some(GridDirection::Long);
                    } else if crossed_down {
                        *pending_cross = Some(GridDirection::Short);
                    } else if (matches!(pending_cross, Some(GridDirection::Long)) && f < s)
                        || (matches!(pending_cross, Some(GridDirection::Short)) && f > s)
                    {
                        *pending_cross = None;
                    }

                    let strong_spread = spread_pct >= *min_spread_pct;
                    let res = if strong_spread && *pending_cross == Some(GridDirection::Long) {
                        *pending_cross = None;
                        Some((
                            Some(GridDirection::Long),
                            false,
                            format!(
                                "双 EMA 金叉扩散（快线 {} > 慢线 {}，偏离 {}%）",
                                f.round_dp(4).normalize(),
                                s.round_dp(4).normalize(),
                                spread_pct.round_dp(2)
                            ),
                        ))
                    } else if strong_spread && *pending_cross == Some(GridDirection::Short) {
                        *pending_cross = None;
                        Some((
                            Some(GridDirection::Short),
                            false,
                            format!(
                                "双 EMA 死叉扩散（快线 {} < 慢线 {}，偏离 {}%）",
                                f.round_dp(4).normalize(),
                                s.round_dp(4).normalize(),
                                spread_pct.round_dp(2)
                            ),
                        ))
                    } else if crossed_up && position_state == TrendPositionState::Short {
                        Some((None, true, "快线上穿慢线，触发空头平仓信号".to_string()))
                    } else if crossed_down && position_state == TrendPositionState::Long {
                        Some((None, true, "快线下穿慢线，触发多头平仓信号".to_string()))
                    } else {
                        None
                    };
                    if res.as_ref().is_some_and(|(_, exit, _)| *exit) && *cooldown_remaining == 0 {
                        *cooldown_remaining = *cooldown_bars;
                    }
                    res
                } else {
                    None
                }
            }
            TemplateEngine::Supertrend { st, prev_dir } => {
                let st_val = st.update(bar.high, bar.low, bar.close);
                self.snapshot.supertrend = st_val.map(|v| v.band);
                self.snapshot.supertrend_dir = st_val.map(|v| match v.direction {
                    TrendDir::Up => "UP".to_string(),
                    TrendDir::Down => "DOWN".to_string(),
                });
                if self.snapshot.atr.is_none() {
                    self.snapshot.atr = st_val.map(|v| v.atr);
                }

                if let Some(v) = st_val {
                    let flipped_up = *prev_dir != Some(TrendDir::Up) && v.direction == TrendDir::Up;
                    let flipped_down =
                        *prev_dir != Some(TrendDir::Down) && v.direction == TrendDir::Down;
                    *prev_dir = Some(v.direction);
                    if flipped_up {
                        Some((
                            Some(GridDirection::Long),
                            false,
                            format!("Supertrend 转多（轨道 {}）", v.band.round_dp(4).normalize()),
                        ))
                    } else if flipped_down {
                        Some((
                            Some(GridDirection::Short),
                            false,
                            format!("Supertrend 转空（轨道 {}）", v.band.round_dp(4).normalize()),
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
        };

        if position_state == TrendPositionState::Flat && *cooldown_remaining > 0 {
            *cooldown_remaining = cooldown_remaining.saturating_sub(1);
            if matches!(desired, Some((Some(_), false, _))) {
                return TrendSignalAction::Hold;
            }
        }

        let Some((maybe_dir, exit_only, reason)) = desired else {
            return TrendSignalAction::Hold;
        };
        if exit_only {
            return if position_state == TrendPositionState::Flat {
                TrendSignalAction::Hold
            } else {
                if let TemplateEngine::DualEma { cooldown_bars, .. } = &self.template {
                    *cooldown_remaining = *cooldown_bars;
                }
                TrendSignalAction::Exit { reason }
            };
        }
        let Some(target_dir) = maybe_dir else {
            return TrendSignalAction::Hold;
        };

        let allows_target = matches!(
            (self.config.direction, target_dir),
            (TrendDirectionMode::Both, _)
                | (TrendDirectionMode::Long, GridDirection::Long)
                | (TrendDirectionMode::Short, GridDirection::Short)
        );

        let action = match (position_state, target_dir) {
            (TrendPositionState::Flat, _) if allows_target => TrendSignalAction::Enter {
                direction: target_dir,
                reason,
            },
            (TrendPositionState::Long, GridDirection::Short) => {
                if self.config.direction == TrendDirectionMode::Both {
                    TrendSignalAction::ReverseFlip {
                        to: GridDirection::Short,
                        reason,
                    }
                } else {
                    TrendSignalAction::Exit { reason }
                }
            }
            (TrendPositionState::Short, GridDirection::Long) => {
                if self.config.direction == TrendDirectionMode::Both {
                    TrendSignalAction::ReverseFlip {
                        to: GridDirection::Long,
                        reason,
                    }
                } else {
                    TrendSignalAction::Exit { reason }
                }
            }
            _ => TrendSignalAction::Hold,
        };

        if let Some(adx_cfg) = &self.config.adx_filter {
            let adx_allows_entry = adx_val.is_some_and(|v| v >= adx_cfg.min_adx);
            if !adx_allows_entry {
                return match action {
                    TrendSignalAction::Enter { .. } | TrendSignalAction::Hold => {
                        TrendSignalAction::Hold
                    }
                    TrendSignalAction::ReverseFlip { reason, .. } => TrendSignalAction::Exit {
                        reason: format!("{reason}（ADX 低于阈值，仅平仓不反手）"),
                    },
                    TrendSignalAction::Exit { .. } => action,
                };
            }
        }
        action
    }
}

pub(crate) fn compute_entry_quantity(
    entry_price: Decimal,
    sizing_atr: Option<Decimal>,
    cfg: &TrendConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if entry_price <= Decimal::ZERO {
        return None;
    }
    let mut target_notional = match cfg.sizing {
        TrendSizingMode::FixedNotional { order_usdc } => order_usdc,
        TrendSizingMode::FixedRiskAtr {
            risk_usdc,
            stop_atr_mult,
            max_position_usdc,
            ..
        } => {
            let atr = sizing_atr.filter(|a| *a > Decimal::ZERO)?;
            let stop_dist = atr.saturating_mul(stop_atr_mult);
            if stop_dist <= Decimal::ZERO {
                return None;
            }
            let raw_qty = risk_usdc.checked_div(stop_dist)?;
            let raw_notional = raw_qty.saturating_mul(entry_price);
            raw_notional.min(max_position_usdc)
        }
    };
    if let Some(cap) = cfg.max_position_usdc {
        target_notional = target_notional.min(cap);
    }
    if target_notional <= Decimal::ZERO {
        return None;
    }
    let raw_qty = target_notional.checked_div(entry_price)?;
    let qty = rules.round_market_quantity(raw_qty);
    let min_qty = rules.market_min_qty.max(rules.min_qty);
    let max_qty = rules.market_max_qty.min(rules.max_qty);
    let notional = qty.checked_mul(entry_price)?;
    (qty >= min_qty && qty <= max_qty && notional >= rules.min_notional).then_some(qty)
}

pub(crate) fn compute_initial_stop_price(
    side: TrendPositionState,
    entry_price: Decimal,
    atr: Option<Decimal>,
    supertrend_band: Option<Decimal>,
    cfg: &TrendConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if entry_price <= Decimal::ZERO {
        return None;
    }
    let sign = match side {
        TrendPositionState::Long => Decimal::ONE,
        TrendPositionState::Short => -Decimal::ONE,
        TrendPositionState::Flat => return None,
    };
    let fixed_atr_sl = match (atr, cfg.stop_atr_mult) {
        (Some(a), Some(mult)) if a > Decimal::ZERO && mult > Decimal::ZERO => {
            let candidate = entry_price - sign * a.saturating_mul(mult);
            if candidate > Decimal::ZERO {
                Some(rules.round_price(candidate))
            } else {
                None
            }
        }
        _ => None,
    };

    let raw = match &cfg.template {
        TrendTemplateConfig::Supertrend { stop_mode, .. } => {
            let st_sl = supertrend_band
                .filter(|b| match side {
                    TrendPositionState::Long => *b > Decimal::ZERO && *b < entry_price,
                    TrendPositionState::Short => *b > entry_price,
                    TrendPositionState::Flat => false,
                })
                .map(|b| rules.round_price(b));
            match stop_mode {
                SupertrendStopMode::SupertrendBand => st_sl.or(fixed_atr_sl),
                SupertrendStopMode::FixedAtrMult => fixed_atr_sl.or(st_sl),
                SupertrendStopMode::TighterOfBoth => match (st_sl, fixed_atr_sl) {
                    (Some(a), Some(b)) => Some(match side {
                        TrendPositionState::Long => a.max(b),
                        TrendPositionState::Short => a.min(b),
                        TrendPositionState::Flat => a,
                    }),
                    (a, b) => a.or(b),
                },
            }
        }
        _ => fixed_atr_sl,
    };

    raw.filter(|p| *p > Decimal::ZERO)
}

pub(crate) fn compute_supertrend_band_stop_candidate(
    side: TrendPositionState,
    reference_price: Decimal,
    supertrend_band: Option<Decimal>,
    supertrend_dir: Option<&str>,
    cfg: &TrendConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if reference_price <= Decimal::ZERO {
        return None;
    }
    let follows_band = matches!(
        &cfg.template,
        TrendTemplateConfig::Supertrend {
            stop_mode: SupertrendStopMode::SupertrendBand | SupertrendStopMode::TighterOfBoth,
            ..
        }
    );
    if !follows_band {
        return None;
    }
    let band = supertrend_band.filter(|b| *b > Decimal::ZERO)?;
    let rounded = rules.round_price(band);
    if rounded <= Decimal::ZERO {
        return None;
    }
    match side {
        TrendPositionState::Long => {
            if !supertrend_dir.is_some_and(|d| d.eq_ignore_ascii_case("UP")) {
                return None;
            }
            (rounded < reference_price).then_some(rounded)
        }
        TrendPositionState::Short => {
            if !supertrend_dir.is_some_and(|d| d.eq_ignore_ascii_case("DOWN")) {
                return None;
            }
            (rounded > reference_price).then_some(rounded)
        }
        TrendPositionState::Flat => None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn recompute_active_stop_loss_on_config_update(
    side: TrendPositionState,
    entry_price: Decimal,
    mark_price: Decimal,
    current_stop_loss: Option<Decimal>,
    stop_atr_changed: bool,
    atr: Option<Decimal>,
    supertrend_band: Option<Decimal>,
    supertrend_dir: Option<&str>,
    cfg: &TrendConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if !stop_atr_changed {
        return current_stop_loss.or_else(|| {
            compute_initial_stop_price(side, entry_price, atr, supertrend_band, cfg, rules)
        });
    }
    let sign = match side {
        TrendPositionState::Long => Decimal::ONE,
        TrendPositionState::Short => -Decimal::ONE,
        TrendPositionState::Flat => return None,
    };
    let fixed_atr_sl = match (atr, cfg.stop_atr_mult) {
        (Some(a), Some(mult))
            if entry_price > Decimal::ZERO && a > Decimal::ZERO && mult > Decimal::ZERO =>
        {
            let candidate = entry_price - sign * a.saturating_mul(mult);
            (candidate > Decimal::ZERO)
                .then(|| rules.round_price(candidate))
                .filter(|p| *p > Decimal::ZERO)
        }
        _ => None,
    };
    match &cfg.template {
        TrendTemplateConfig::Supertrend { stop_mode, .. } => {
            let ref_px = if mark_price > Decimal::ZERO {
                mark_price
            } else {
                entry_price
            };
            let live_band_sl = compute_supertrend_band_stop_candidate(
                side,
                ref_px,
                supertrend_band,
                supertrend_dir,
                cfg,
                rules,
            );
            let effective_band_sl = match (side, live_band_sl, current_stop_loss) {
                (TrendPositionState::Long, Some(b), Some(cur)) => Some(b.max(cur)),
                (TrendPositionState::Short, Some(b), Some(cur)) => Some(b.min(cur)),
                (_, b, cur) => b.or(cur),
            };
            match stop_mode {
                SupertrendStopMode::SupertrendBand => effective_band_sl.or(fixed_atr_sl),
                SupertrendStopMode::FixedAtrMult => fixed_atr_sl.or(live_band_sl),
                SupertrendStopMode::TighterOfBoth => {
                    match (live_band_sl.or(current_stop_loss), fixed_atr_sl) {
                        (Some(a), Some(b)) => Some(match side {
                            TrendPositionState::Long => a.max(b),
                            TrendPositionState::Short => a.min(b),
                            TrendPositionState::Flat => a,
                        }),
                        (a, b) => a.or(b),
                    }
                }
            }
        }
        _ => fixed_atr_sl,
    }
}

pub(crate) fn compute_trailing_stop_price(
    side: TrendPositionState,
    entry_price: Decimal,
    extreme_price: Decimal,
    atr: Option<Decimal>,
    cfg: &TrendConfig,
    rules: &SymbolRules,
) -> Option<Decimal> {
    if entry_price <= Decimal::ZERO || extreme_price <= Decimal::ZERO {
        return None;
    }
    let gain_pct = match side {
        TrendPositionState::Long => (extreme_price - entry_price) * dec!(100) / entry_price,
        TrendPositionState::Short => (entry_price - extreme_price) * dec!(100) / entry_price,
        TrendPositionState::Flat => return None,
    };
    if let Some(activation) = cfg.trailing_activation_pct {
        if gain_pct < activation {
            return None;
        }
    }

    let sign = match side {
        TrendPositionState::Long => Decimal::ONE,
        TrendPositionState::Short => -Decimal::ONE,
        TrendPositionState::Flat => return None,
    };
    let mut best: Option<Decimal> = None;

    if let Some(cb) = cfg.trailing_callback_pct {
        let rate = cb / dec!(100);
        let p = rules.round_price(extreme_price * (Decimal::ONE - sign * rate));
        if p > Decimal::ZERO {
            best = Some(p);
        }
    }
    if let (Some(atr_mult), Some(a)) = (cfg.trailing_atr_mult, atr.filter(|v| *v > Decimal::ZERO)) {
        let p = rules.round_price(extreme_price - sign * a.saturating_mul(atr_mult));
        if p > Decimal::ZERO {
            best = Some(match best {
                Some(prev) if side == TrendPositionState::Long => prev.max(p),
                Some(prev) => prev.min(p),
                None => p,
            });
        }
    }
    best
}

pub(crate) fn trailing_stop_breached(
    side: TrendPositionState,
    mark_price: Decimal,
    trailing_stop: Decimal,
) -> bool {
    match side {
        TrendPositionState::Long => mark_price <= trailing_stop,
        TrendPositionState::Short => mark_price >= trailing_stop,
        TrendPositionState::Flat => false,
    }
}

pub(crate) fn should_move_stop_loss(
    side: TrendPositionState,
    current_sl: Option<Decimal>,
    candidate_sl: Decimal,
    atr: Option<Decimal>,
    debounce_pct: Decimal,
) -> bool {
    let Some(cur) = current_sl else {
        return true;
    };
    if cur <= Decimal::ZERO || candidate_sl <= Decimal::ZERO {
        return false;
    }
    let improves = match side {
        TrendPositionState::Long => candidate_sl > cur,
        TrendPositionState::Short => candidate_sl < cur,
        TrendPositionState::Flat => false,
    };
    if !improves {
        return false;
    }
    let pct_delta = cur.saturating_mul(debounce_pct) / dec!(100);
    let atr_delta = atr
        .filter(|a| *a > Decimal::ZERO)
        .map(|a| a.saturating_mul(dec!(0.2)))
        .unwrap_or(Decimal::ZERO);
    let threshold = if atr_delta > Decimal::ZERO {
        pct_delta.min(atr_delta)
    } else {
        pct_delta
    };
    (candidate_sl - cur).abs() >= threshold
}
