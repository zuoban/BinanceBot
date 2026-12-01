use anyhow::{ensure, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::VecDeque;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DonchianValue {
    pub(crate) upper: Decimal,
    pub(crate) lower: Decimal,
    pub(crate) mid: Decimal,
}

#[derive(Debug, Clone)]
pub(crate) struct DonchianChannel {
    period: usize,
    window: VecDeque<(Decimal, Decimal)>,
}

impl DonchianChannel {
    pub(crate) fn new(period: usize) -> Result<Self> {
        ensure!(period > 0, "Donchian period must be >= 1");
        Ok(Self {
            period,
            window: VecDeque::with_capacity(period + 1),
        })
    }

    /// Returns the channel computed strictly from the prior `period` bars already pushed,
    /// avoiding lookahead bias when evaluating breakout on the newly closed bar.
    #[must_use]
    pub(crate) fn previous_channel(&self) -> Option<DonchianValue> {
        if self.window.len() < self.period {
            return None;
        }
        let mut iter = self.window.iter();
        let (first_h, first_l) = *iter.next()?;
        let (mut upper, mut lower) = (first_h, first_l);
        for &(h, l) in iter {
            if h > upper {
                upper = h;
            }
            if l < lower {
                lower = l;
            }
        }
        Some(DonchianValue {
            upper,
            lower,
            mid: (upper + lower) / dec!(2),
        })
    }

    pub(crate) fn update(&mut self, high: Decimal, low: Decimal) -> Option<DonchianValue> {
        if self.window.len() == self.period {
            self.window.pop_front();
        }
        self.window.push_back((high, low));
        self.previous_channel()
    }
}
