use super::Rma;
use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[derive(Debug, Clone)]
pub(crate) struct Rsi {
    avg_gain: Rma,
    avg_loss: Rma,
    prev_close: Option<Decimal>,
    current: Option<Decimal>,
}

impl Rsi {
    pub(crate) fn new(period: usize) -> Result<Self> {
        Ok(Self {
            avg_gain: Rma::new(period)?,
            avg_loss: Rma::new(period)?,
            prev_close: None,
            current: None,
        })
    }

    pub(crate) fn update(&mut self, close: Decimal) -> Option<Decimal> {
        let Some(prev) = self.prev_close else {
            self.prev_close = Some(close);
            return None;
        };
        self.prev_close = Some(close);
        let delta = close - prev;
        let gain = if delta > Decimal::ZERO {
            delta
        } else {
            Decimal::ZERO
        };
        let loss = if delta < Decimal::ZERO {
            -delta
        } else {
            Decimal::ZERO
        };
        let ag = self.avg_gain.update(gain);
        let al = self.avg_loss.update(loss);
        if let (Some(ag), Some(al)) = (ag, al) {
            let rsi = if ag.is_zero() && al.is_zero() {
                dec!(50)
            } else if al.is_zero() {
                dec!(100)
            } else if ag.is_zero() {
                Decimal::ZERO
            } else {
                let rs = ag / al;
                dec!(100) - dec!(100) / (Decimal::ONE + rs)
            };
            self.current = Some(rsi);
        }
        self.current
    }

    #[must_use]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn value(&self) -> Option<Decimal> {
        self.current
    }
}
