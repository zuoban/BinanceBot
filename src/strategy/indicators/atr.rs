use anyhow::{ensure, Result};
use rust_decimal::Decimal;

/// Wilder's smoothed moving average (RMA), implemented strictly in `Decimal`.
#[derive(Debug, Clone)]
pub(crate) struct Rma {
    period: usize,
    period_dec: Decimal,
    warmup_count: usize,
    warmup_sum: Decimal,
    current: Option<Decimal>,
}

impl Rma {
    pub(crate) fn new(period: usize) -> Result<Self> {
        ensure!(period > 0, "RMA period must be >= 1");
        Ok(Self {
            period,
            period_dec: Decimal::from(period as u64),
            warmup_count: 0,
            warmup_sum: Decimal::ZERO,
            current: None,
        })
    }

    pub(crate) fn update(&mut self, value: Decimal) -> Option<Decimal> {
        match self.current {
            Some(prev) => {
                let next = prev + (value - prev) / self.period_dec;
                self.current = Some(next);
            }
            None => {
                self.warmup_sum += value;
                self.warmup_count += 1;
                if self.warmup_count == self.period {
                    self.current = Some(self.warmup_sum / self.period_dec);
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

/// Average True Range (ATR) using exact `Decimal` True Range and Wilder RMA smoothing.
#[derive(Debug, Clone)]
pub(crate) struct Atr {
    rma: Rma,
    prev_close: Option<Decimal>,
}

impl Atr {
    pub(crate) fn new(period: usize) -> Result<Self> {
        Ok(Self {
            rma: Rma::new(period)?,
            prev_close: None,
        })
    }

    pub(crate) fn update(
        &mut self,
        high: Decimal,
        low: Decimal,
        close: Decimal,
    ) -> Option<Decimal> {
        let range = (high - low).abs();
        let tr = match self.prev_close {
            Some(prev) => range.max((high - prev).abs()).max((low - prev).abs()),
            None => range,
        };
        self.prev_close = Some(close);
        self.rma.update(tr)
    }

    #[must_use]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn value(&self) -> Option<Decimal> {
        self.rma.value()
    }
}
