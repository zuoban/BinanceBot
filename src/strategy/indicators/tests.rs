use super::*;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[test]
fn ema_matches_reference_sequence_after_sma_seed() {
    assert!(Ema::new(0).is_err());
    let mut ema = Ema::new(3).unwrap();
    // Period = 3 -> alpha = 2 / 4 = 0.5
    assert_eq!(ema.update(dec!(10)), None);
    assert_eq!(ema.update(dec!(20)), None);
    // Bar 3 SMA seed: (10 + 20 + 30) / 3 = 20
    assert_eq!(ema.update(dec!(30)), Some(dec!(20)));
    // Bar 4: 0.5 * 40 + 0.5 * 20 = 30
    assert_eq!(ema.update(dec!(40)), Some(dec!(30)));
    // Bar 5: 0.5 * 20 + 0.5 * 30 = 25
    assert_eq!(ema.update(dec!(20)), Some(dec!(25)));
    assert_eq!(ema.value(), Some(dec!(25)));
}

#[test]
fn rma_and_atr_match_hand_calculated_wilder_values() {
    assert!(Rma::new(0).is_err());
    assert!(Atr::new(0).is_err());

    let mut rma = Rma::new(3).unwrap();
    assert_eq!(rma.update(dec!(3)), None);
    assert_eq!(rma.update(dec!(6)), None);
    assert_eq!(rma.update(dec!(9)), Some(dec!(6)));
    // Bar 4: 6 + (12 - 6) / 3 = 8
    assert_eq!(rma.update(dec!(12)), Some(dec!(8)));
    assert_eq!(rma.value(), Some(dec!(8)));

    let mut atr = Atr::new(3).unwrap();
    // Bar 1 (TR = 11 - 9 = 2), prev_close=10
    assert_eq!(atr.update(dec!(11), dec!(9), dec!(10)), None);
    // Bar 2 gap up (H=15, L=12, prevC=10 -> TR = max(3, 5, 2) = 5), prev_close=14
    assert_eq!(atr.update(dec!(15), dec!(12), dec!(14)), None);
    // Bar 3 (H=16, L=11, prevC=14 -> TR = max(5, 2, 3) = 5), SMA TR = (2 + 5 + 5)/3 = 4
    assert_eq!(atr.update(dec!(16), dec!(11), dec!(12)), Some(dec!(4)));
    // Bar 4 (H=14, L=12, prevC=12 -> TR = 2), ATR = 4 + (2 - 4)/3 = 10/3
    let bar4 = atr.update(dec!(14), dec!(12), dec!(13)).unwrap();
    assert!((bar4 - (dec!(10) / dec!(3))).abs() < dec!(0.0000000001));
    assert_eq!(atr.value(), Some(bar4));
}

#[test]
fn donchian_previous_channel_avoids_lookahead_and_tracks_window() {
    assert!(DonchianChannel::new(0).is_err());
    let mut dc = DonchianChannel::new(3).unwrap();
    assert_eq!(dc.previous_channel(), None);
    assert_eq!(dc.update(dec!(10), dec!(8)), None);
    assert_eq!(dc.update(dec!(12), dec!(9)), None);
    let c3 = dc.update(dec!(11), dec!(7)).unwrap();
    assert_eq!(c3.upper, dec!(12));
    assert_eq!(c3.lower, dec!(7));
    assert_eq!(c3.mid, dec!(9.5));

    // Before pushing bar 4, previous_channel reflects bars 1..=3.
    let prior = dc.previous_channel().unwrap();
    assert_eq!(prior.upper, dec!(12));
    assert_eq!(prior.lower, dec!(7));

    // Bar 4 drops bar 1 (10, 8) and pushes (15, 10) -> window bars 2..=4.
    let c4 = dc.update(dec!(15), dec!(10)).unwrap();
    assert_eq!(c4.upper, dec!(15));
    assert_eq!(c4.lower, dec!(7));
    assert_eq!(c4.mid, dec!(11));

    // Bar 5 pushes (14, 11), dropping bar 2 -> lower rises to 7? No, bar 3 had 7. Bar 6 drops bar 3.
    let _ = dc.update(dec!(14), dec!(11)).unwrap();
    let c6 = dc.update(dec!(13), dec!(12)).unwrap();
    assert_eq!(c6.upper, dec!(15));
    assert_eq!(c6.lower, dec!(10));
}

#[test]
fn rsi_handles_flat_rising_falling_and_mixed_sequences() {
    assert!(Rsi::new(0).is_err());

    // Flat prices -> RSI = 50 after warmup (period + 1 closes)
    let mut flat = Rsi::new(3).unwrap();
    for _ in 0..3 {
        assert_eq!(flat.update(dec!(100)), None);
    }
    assert_eq!(flat.update(dec!(100)), Some(dec!(50)));

    // Monotonic rise -> RSI = 100
    let mut up = Rsi::new(3).unwrap();
    assert_eq!(up.update(dec!(10)), None);
    assert_eq!(up.update(dec!(11)), None);
    assert_eq!(up.update(dec!(12)), None);
    assert_eq!(up.update(dec!(13)), Some(dec!(100)));

    // Monotonic drop -> RSI = 0
    let mut down = Rsi::new(3).unwrap();
    assert_eq!(down.update(dec!(13)), None);
    assert_eq!(down.update(dec!(12)), None);
    assert_eq!(down.update(dec!(11)), None);
    assert_eq!(down.update(dec!(10)), Some(Decimal::ZERO));

    // Mixed exact check: closes [10, 12, 11, 14] -> diffs [+2, -1, +3] -> avg_gain = 5/3, avg_loss = 1/3 -> RS = 5 -> RSI = 100 - 100/6 = 83.333...
    let mut mixed = Rsi::new(3).unwrap();
    mixed.update(dec!(10));
    mixed.update(dec!(12));
    mixed.update(dec!(11));
    let val = mixed.update(dec!(14)).unwrap();
    let expected = dec!(100) - dec!(100) / dec!(6);
    assert!((val - expected).abs() < dec!(0.0000000001));
    assert_eq!(mixed.value(), Some(val));
}

#[test]
fn supertrend_flips_direction_and_preserves_ratcheted_bands() {
    assert!(Supertrend::new(2, Decimal::ZERO).is_err());
    let mut st = Supertrend::new(2, dec!(2)).unwrap();
    assert_eq!(st.update(dec!(102), dec!(98), dec!(100)), None);
    let v2 = st.update(dec!(112), dec!(106), dec!(111)).unwrap();
    assert_eq!(v2.direction, TrendDir::Up);
    assert_eq!(v2.band, v2.lower_band);

    // Mild pullback staying above lower_band keeps TrendDir::Up and never drops lower_band
    let v3 = st.update(dec!(111), dec!(104), dec!(106)).unwrap();
    assert_eq!(v3.direction, TrendDir::Up);
    assert!(v3.lower_band >= v2.lower_band);

    // Sharp selloff closes below active lower_band -> flips to TrendDir::Down
    let v4 = st.update(dec!(105), dec!(80), dec!(82)).unwrap();
    assert_eq!(v4.direction, TrendDir::Down);
    assert_eq!(v4.band, v4.upper_band);
    assert_eq!(st.value(), Some(v4));
}

#[test]
fn adx_distinguishes_strong_trend_from_sideways_chop() {
    assert!(Adx::new(0).is_err());

    // Strong monotonic uptrend -> ADX warms up after 2 * period bars and approaches 100
    let mut trend = Adx::new(3).unwrap();
    let mut last_trend = None;
    for i in 0..8 {
        let base = Decimal::from(100 + i * 5);
        last_trend = trend.update(base + dec!(2), base - dec!(1), base + dec!(1));
        if i < 5 {
            assert_eq!(last_trend, None, "bar {i} should still be warming up");
        }
    }
    let trend_val = last_trend.expect("ADX should be ready after 2 * period bars");
    assert!(trend_val > dec!(80), "expected high ADX, got {trend_val}");
    assert_eq!(trend.value(), Some(trend_val));

    // Sideways chop alternating symmetrically -> low ADX (well below 25)
    let mut chop = Adx::new(3).unwrap();
    let mut last_chop = None;
    for i in 0..20 {
        let (h, l, c) = if i % 2 == 0 {
            (dec!(105), dec!(99), dec!(103))
        } else {
            (dec!(104), dec!(98), dec!(100))
        };
        last_chop = chop.update(h, l, c);
    }
    let chop_val = last_chop.unwrap();
    assert!(
        chop_val < dec!(25),
        "expected low ADX in chop, got {chop_val}"
    );

    // Completely flat market (zero TR) -> ADX = 0 without division-by-zero panic
    let mut flat = Adx::new(2).unwrap();
    let mut last_flat = None;
    for _ in 0..5 {
        last_flat = flat.update(dec!(100), dec!(100), dec!(100));
    }
    assert_eq!(last_flat, Some(Decimal::ZERO));
}
