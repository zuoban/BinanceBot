use anyhow::{ensure, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[derive(Debug, Clone)]
pub(crate) struct Ema {
    period: usize,
    alpha: Decimal,
    warmup_count: usize,
    warmup_sum: Decimal,
    current: Option<Decimal>,
}

impl Ema {
    pub(crate) fn new(period: usize) -> Result<Self> {
        ensure!(period > 0, "EMA period must be >= 1");
        let denom = Decimal::from(period.saturating_add(1) as u64);
        let alpha = dec!(2) / denom;
        Ok(Self {
            period,
            alpha,
            warmup_count: 0,
            warmup_sum: Decimal::ZERO,
            current: None,
        })
    }

    pub(crate) fn update(&mut self, value: Decimal) -> Option<Decimal> {
        match self.current {
            Some(prev) => {
                let next = self.alpha * value + (Decimal::ONE - self.alpha) * prev;
                self.current = Some(next);
            }
            None => {
                self.warmup_sum += value;
                self.warmup_count += 1;
                if self.warmup_count == self.period {
                    self.current = Some(self.warmup_sum / Decimal::from(self.period as u64));
                }
            }
        }
        self.current
    }

    #[must_use]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn value(&self) -> Option<Decimal> {
        self.current
    }
}
