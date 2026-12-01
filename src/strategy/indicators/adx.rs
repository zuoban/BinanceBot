use anyhow::{ensure, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::Rma;

/// Wilder's Average Directional Index (ADX), implemented strictly in `Decimal`.
#[derive(Debug, Clone)]
pub(crate) struct Adx {
    tr_rma: Rma,
    plus_dm_rma: Rma,
    minus_dm_rma: Rma,
    dx_rma: Rma,
    prev_high: Option<Decimal>,
    prev_low: Option<Decimal>,
    prev_close: Option<Decimal>,
}

impl Adx {
    pub(crate) fn new(period: usize) -> Result<Self> {
        ensure!(period > 0, "ADX period must be >= 1");
        Ok(Self {
            tr_rma: Rma::new(period)?,
            plus_dm_rma: Rma::new(period)?,
            minus_dm_rma: Rma::new(period)?,
            dx_rma: Rma::new(period)?,
            prev_high: None,
            prev_low: None,
            prev_close: None,
        })
    }

    pub(crate) fn update(
        &mut self,
        high: Decimal,
        low: Decimal,
        close: Decimal,
    ) -> Option<Decimal> {
        let out = if let (Some(prev_h), Some(prev_l), Some(prev_c)) =
            (self.prev_high, self.prev_low, self.prev_close)
        {
            let up_move = high - prev_h;
            let down_move = prev_l - low;
            let plus_dm = if up_move > down_move && up_move > Decimal::ZERO {
                up_move
            } else {
                Decimal::ZERO
            };
            let minus_dm = if down_move > up_move && down_move > Decimal::ZERO {
                down_move
            } else {
                Decimal::ZERO
            };
            let tr = (high - low)
                .max((high - prev_c).abs())
                .max((low - prev_c).abs());

            let tr_avg = self.tr_rma.update(tr);
            let pdm_avg = self.plus_dm_rma.update(plus_dm);
            let mdm_avg = self.minus_dm_rma.update(minus_dm);

            if let (Some(tr_val), Some(pdm_val), Some(mdm_val)) = (tr_avg, pdm_avg, mdm_avg) {
                let dx = if tr_val > Decimal::ZERO {
                    let plus_di = pdm_val * dec!(100) / tr_val;
                    let minus_di = mdm_val * dec!(100) / tr_val;
                    let di_sum = plus_di + minus_di;
                    if di_sum > Decimal::ZERO {
                        (plus_di - minus_di).abs() * dec!(100) / di_sum
                    } else {
                        Decimal::ZERO
                    }
                } else {
                    Decimal::ZERO
                };
                self.dx_rma.update(dx)
            } else {
                None
            }
        } else {
            None
        };

        self.prev_high = Some(high);
        self.prev_low = Some(low);
        self.prev_close = Some(close);
        out
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn value(&self) -> Option<Decimal> {
        self.dx_rma.value()
    }
}
