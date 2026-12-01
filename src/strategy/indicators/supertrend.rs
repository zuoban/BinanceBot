use super::Atr;
use anyhow::{ensure, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrendDir {
    Up,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SupertrendValue {
    pub(crate) direction: TrendDir,
    pub(crate) band: Decimal,
    pub(crate) upper_band: Decimal,
    pub(crate) lower_band: Decimal,
    pub(crate) atr: Decimal,
}

#[derive(Debug, Clone)]
pub(crate) struct Supertrend {
    atr: Atr,
    multiplier: Decimal,
    prev_close: Option<Decimal>,
    prev_upper: Option<Decimal>,
    prev_lower: Option<Decimal>,
    current: Option<SupertrendValue>,
}

impl Supertrend {
    pub(crate) fn new(atr_period: usize, multiplier: Decimal) -> Result<Self> {
        ensure!(
            multiplier > Decimal::ZERO,
            "Supertrend multiplier must be > 0"
        );
        Ok(Self {
            atr: Atr::new(atr_period)?,
            multiplier,
            prev_close: None,
            prev_upper: None,
            prev_lower: None,
            current: None,
        })
    }

    pub(crate) fn update(
        &mut self,
        high: Decimal,
        low: Decimal,
        close: Decimal,
    ) -> Option<SupertrendValue> {
        let prev_close = self.prev_close;
        self.prev_close = Some(close);
        let atr = self.atr.update(high, low, close)?;
        let hl2 = (high + low) / dec!(2);
        let offset = self.multiplier * atr;
        let basic_upper = hl2 + offset;
        let basic_lower = hl2 - offset;

        let upper_band = match (self.prev_upper, prev_close) {
            (Some(pu), Some(pc)) if !(basic_upper < pu || pc > pu) => pu,
            _ => basic_upper,
        };
        let lower_band = match (self.prev_lower, prev_close) {
            (Some(pl), Some(pc)) if !(basic_lower > pl || pc < pl) => pl,
            _ => basic_lower,
        };

        let direction = match self.current.map(|v| v.direction) {
            None => {
                if close >= hl2 {
                    TrendDir::Up
                } else {
                    TrendDir::Down
                }
            }
            Some(TrendDir::Up) => {
                if close < lower_band {
                    TrendDir::Down
                } else {
                    TrendDir::Up
                }
            }
            Some(TrendDir::Down) => {
                if close > upper_band {
                    TrendDir::Up
                } else {
                    TrendDir::Down
                }
            }
        };

        let band = match direction {
            TrendDir::Up => lower_band,
            TrendDir::Down => upper_band,
        };

        self.prev_upper = Some(upper_band);
        self.prev_lower = Some(lower_band);
        let value = SupertrendValue {
            direction,
            band,
            upper_band,
            lower_band,
            atr,
        };
        self.current = Some(value);
        self.current
    }

    #[must_use]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn value(&self) -> Option<SupertrendValue> {
        self.current
    }
}
