use super::*;
use rust_decimal_macros::dec;

fn params(grid: impl FnOnce(&mut GridConfig)) -> BacktestParams {
    let mut config = GridConfig {
        grid_interval: dec!(1),
        order_amount_usdc: dec!(100),
        buy_window: 3,
        sell_window: 3,
        max_position_usdc: None,
        ..GridConfig::default()
    };
    grid(&mut config);
    BacktestParams {
        grid: config,
        rules: SymbolRules::default(),
        maker_fee_rate: dec!(0.0002),
        funding_rate_8h: Decimal::ZERO,
        capital: dec!(1000),
        exit_floor_spacings: None,
    }
}

fn ticks(prices: &[Decimal]) -> Vec<Candle> {
    prices
        .iter()
        .enumerate()
        .map(|(i, price)| Candle::tick(i as i64 * 60_000, *price))
        .collect()
}

#[test]
fn reaching_the_cap_pauses_before_a_closing_fill() {
    let mut p = params(|g| {
        g.buy_window = 1;
        g.sell_window = 1;
        g.min_price = Some(dec!(99));
        g.max_position_usdc = Some(dec!(100));
        g.pause_on_max_position = true;
    });
    p.rules.step_size = Decimal::ONE;
    p.rules.min_qty = Decimal::ONE;
    let report = run(&p, &ticks(&[dec!(99.5), dec!(99), dec!(100)])).unwrap();

    assert_eq!((report.buys, report.sells), (1, 0));
    assert_eq!(report.final_position, Decimal::ONE);
    assert_eq!(report.realized_pnl, Decimal::ZERO);
    assert_eq!(report.paused_at_ms, Some(120_000));
    assert_eq!(report.peak_position_notional, dec!(100));
}

#[test]
fn regular_closing_allocation_preserves_the_remainder_queue() {
    let p = params(|g| g.grid_interval = dec!(10));
    let mut sim = Sim::new(&p, dec!(20), 0);
    sim.maintain();
    sim.move_to(dec!(10));
    assert!(sim.orders.iter().any(|o| {
        o.side == OrderSide::Sell && o.price == dec!(40) && o.qty == dec!(1.67) && o.remainder
    }));

    sim.move_to(dec!(30));
    for _ in 0..3 {
        sim.maintain();
        let exits: Vec<_> = sim
            .orders
            .iter()
            .filter(|o| o.side == OrderSide::Sell)
            .collect();
        assert_eq!(exits.len(), 1);
        assert_eq!((exits[0].price, exits[0].qty), (dec!(40), dec!(1.67)));
        assert!(exits[0].remainder);
    }

    let report = run(&p, &ticks(&[dec!(20), dec!(10), dec!(30), dec!(40)])).unwrap();
    assert_eq!((report.buys, report.sells), (1, 3));
    assert_eq!(report.final_position, Decimal::ZERO);
    assert_eq!(report.realized_pnl, dec!(166.7));
}

#[test]
fn remainder_requires_a_valid_ordinary_quantity_at_its_price() {
    let mut p = params(|g| {
        g.buy_window = 1;
        g.sell_window = 1;
    });
    p.rules.step_size = Decimal::ONE;
    p.rules.min_qty = Decimal::ONE;
    let report = run(&p, &ticks(&[dec!(101), dec!(100), dec!(101)])).unwrap();

    assert_eq!((report.buys, report.sells), (1, 0));
    assert_eq!(report.final_position, Decimal::ONE);
    assert_eq!(report.realized_pnl, Decimal::ZERO);
}

#[test]
fn remainder_top_up_is_capped_and_promoted_to_an_ordinary_order() {
    let p = params(|g| {
        g.grid_interval = dec!(10);
        g.buy_window = 1;
        g.sell_window = 1;
    });
    let mut sim = Sim::new(&p, dec!(30), 0);
    sim.size = dec!(3);
    sim.entry = dec!(10);
    sim.orders.push(BtOrder {
        side: OrderSide::Sell,
        price: dec!(40),
        qty: dec!(1.67),
        remainder: true,
    });
    sim.maintain();

    let exits: Vec<_> = sim
        .orders
        .iter()
        .filter(|o| o.side == OrderSide::Sell)
        .collect();
    assert_eq!(exits.len(), 1);
    assert_eq!((exits[0].price, exits[0].qty), (dec!(40), dec!(2.5)));
    assert!(!exits[0].remainder);
    sim.move_to(dec!(40));
    assert_eq!(sim.size, dec!(0.5));
    assert_eq!(sim.sells, 1);
}

#[test]
fn replay_rejects_invalid_caps_and_price_bounds_in_restrict_only_mode() {
    let candles = ticks(&[dec!(100)]);
    for cap in [Decimal::ZERO, -Decimal::ONE] {
        let p = params(|g| g.max_position_usdc = Some(cap));
        assert!(run(&p, &candles).is_err());
    }
    for (minimum, maximum) in [
        (Some(dec!(110)), Some(dec!(90))),
        (Some(Decimal::ZERO), None),
        (Some(-Decimal::ONE), None),
        (None, Some(Decimal::ZERO)),
        (None, Some(-Decimal::ONE)),
    ] {
        let p = params(|g| {
            g.min_price = minimum;
            g.max_price = maximum;
        });
        assert!(run(&p, &candles).is_err());
    }
}

#[test]
fn permissive_custom_filters_cannot_create_zero_quantity_fills() {
    let mut p = params(|g| {
        g.buy_window = 1;
        g.sell_window = 1;
    });
    p.rules.step_size = Decimal::ONE;
    p.rules.min_qty = Decimal::ZERO;
    p.rules.min_notional = Decimal::ZERO;
    let report = run(&p, &ticks(&[dec!(102), dec!(101), dec!(102)])).unwrap();

    assert_eq!(report.fills, 0);
    assert_eq!(report.final_position, Decimal::ZERO);
    assert_eq!(report.fees, Decimal::ZERO);
}

#[test]
fn closing_fills_preserve_pre_fill_peak_notional_and_equity() {
    let mut p = params(|g| {
        g.buy_window = 1;
        g.sell_window = 1;
    });
    p.rules.step_size = Decimal::ONE;
    p.rules.min_qty = Decimal::ONE;
    p.maker_fee_rate = Decimal::ZERO;
    let candles = ticks(&[dec!(100), dec!(99), dec!(100)]);
    let report = run(&p, &candles).unwrap();

    assert_eq!(report.final_position, Decimal::ZERO);
    assert_eq!(report.peak_position_notional, dec!(100));
    assert_eq!(report.net_total, Decimal::ONE);

    // Before paying the closing fee, marked equity peaks at 0.01. The next
    // fee lowers it to -0.99, a drawdown of 1 rather than 0.99.
    p.maker_fee_rate = dec!(0.01);
    let with_fees = run(&p, &candles).unwrap();
    assert_eq!(with_fees.max_drawdown, Decimal::ONE);
    assert_eq!(with_fees.net_total, dec!(-0.99));

    p.maker_fee_rate = dec!(-0.0002);
    assert!(run(&p, &candles).is_err());
}

#[test]
fn one_round_trip_earns_one_spacing_minus_fees() {
    let report = run(
        &params(|_| {}),
        &ticks(&[dec!(100), dec!(98.5), dec!(100.5)]),
    )
    .unwrap();
    // Buy 1.01 @ 99, sell 1.00 @ 100 (quantity rounds per price).
    assert_eq!((report.buys, report.sells), (1, 1));
    assert_eq!(report.realized_pnl, dec!(1));
    // 1.01 * 99 + 1.00 * 100 = 199.99 notional at 0.02%.
    assert_eq!(report.fees, dec!(0.0400));
    assert_eq!(report.final_position, dec!(0.01));
}

#[test]
fn a_fast_move_keeps_filling_through_new_levels() {
    // Window is 3 levels deep, yet a drop of 6 levels must fill more than 3 buys because
    // the window is re-maintained after every fill.
    let report = run(&params(|_| {}), &ticks(&[dec!(100), dec!(93.5)])).unwrap();
    assert_eq!(report.buys, 6);
    assert_eq!(report.sells, 0);
}

#[test]
fn pause_at_the_cap_cancels_everything() {
    let report = run(
        &params(|g| {
            g.max_position_usdc = Some(dec!(150));
            g.pause_on_max_position = true;
        }),
        &ticks(&[dec!(100), dec!(95)]),
    )
    .unwrap();
    assert_eq!(report.buys, 1);
    assert!(report.paused_at_ms.is_some());
}

#[test]
fn cancel_opening_at_the_cap_keeps_exits_and_resumes() {
    let p = params(|g| {
        g.max_position_usdc = Some(dec!(150));
        g.cancel_opening_on_max_position = true;
    });
    let mut sim = Sim::new(&p, dec!(100), 0);
    sim.maintain();
    assert!(sim.orders.iter().any(|o| o.side == OrderSide::Buy));

    // Position value 200 is above the 150 cap: openings are cancelled, exits stay.
    sim.size = dec!(2);
    sim.entry = dec!(100);
    sim.maintain();
    assert!(sim.paused.is_none());
    assert!(sim.orders.iter().all(|o| o.side == OrderSide::Sell));
    assert!(!sim.orders.is_empty());

    // Back under the cap with room for another order: openings return.
    sim.size = dec!(0.5);
    sim.maintain();
    assert!(sim.orders.iter().any(|o| o.side == OrderSide::Buy));
}

#[test]
fn short_grid_profits_when_price_falls_back() {
    let report = run(
        &params(|g| g.direction = GridDirection::Short),
        &ticks(&[dec!(100), dec!(101.5), dec!(99.5)]),
    )
    .unwrap();
    assert_eq!((report.sells, report.buys), (1, 1));
    assert!(report.realized_pnl > Decimal::ZERO);
}

#[test]
fn funding_is_charged_to_longs_each_eight_hours() {
    let mut p = params(|_| {});
    p.funding_rate_8h = dec!(0.001);
    let eight_hours = FUNDING_PERIOD_MS;
    let candles = vec![
        Candle::tick(eight_hours - 60_000, dec!(100)),
        Candle::tick(eight_hours - 30_000, dec!(98.5)),
        Candle::tick(eight_hours + 60_000, dec!(98.5)),
    ];
    let report = run(&p, &candles).unwrap();
    // Long 1.01 @ 99 held across one boundary: 1.01 * 98.5 * 0.001.
    assert_eq!(report.funding, dec!(0.0995));
}

#[test]
fn csv_accepts_ticks_candles_and_a_header() {
    let ticks = parse_csv("time,price\n1000,100.5\n2000,101\n").unwrap();
    assert_eq!(
        ticks,
        vec![
            Candle::tick(1000, dec!(100.5)),
            Candle::tick(2000, dec!(101))
        ]
    );
    let candles = parse_csv("1000,100,102,99,101,12.5,x\n").unwrap();
    assert_eq!(
        candles,
        vec![Candle {
            time_ms: 1000,
            open: dec!(100),
            high: dec!(102),
            low: dec!(99),
            close: dec!(101)
        }]
    );
    assert!(parse_csv("1000,100,101\n").is_err());
}

#[test]
fn average_cost_accounting_matches_cash_flow_on_a_noisy_path() {
    for direction in [GridDirection::Long, GridDirection::Short] {
        let p = params(|g| {
            g.direction = direction;
            g.grid_interval = dec!(0.5);
        });
        let mut sim = Sim::new(&p, dec!(100), 0);
        sim.maintain();
        let mut seed: u64 = 12345;
        let mut price = dec!(100);
        for _ in 0..3000 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let step = Decimal::from((seed >> 33) % 21) / dec!(10) - dec!(1);
            price = (price + step).max(dec!(60));
            sim.move_to(price);
        }
        assert!(sim.fills > 100);
        let gross = sim.realized + sim.unrealized();
        // The weighted-average entry divides, so allow Decimal rounding dust.
        let expected = sim.cash_flow + sim.size * sim.market;
        assert!(
            (gross - expected).abs() < dec!(0.000000001),
            "{gross} vs {expected}"
        );
    }
}

#[test]
fn sweep_runs_every_combination_over_the_same_candles_best_first() {
    let candles = ticks(&[dec!(100), dec!(97), dec!(103), dec!(97), dec!(103)]);
    let base = params(|_| {});
    let intervals = [dec!(1), dec!(2), dec!(0.5)];
    let rows = sweep(
        &base,
        &intervals,
        &[dec!(100), dec!(200)],
        &[3],
        &[3, 5],
        &candles,
    )
    .unwrap();
    assert_eq!(rows.len(), 3 * 2 * 2);
    assert!(rows
        .windows(2)
        .all(|w| w[0].report.net_total >= w[1].report.net_total));
    // Each row matches a standalone replay of the same parameters.
    for row in &rows {
        let mut single = base.clone();
        single.grid.grid_interval = row.grid_interval;
        single.grid.order_amount_usdc = row.order_amount_usdc;
        single.grid.buy_window = row.buy_window;
        single.grid.sell_window = row.sell_window;
        let alone = run(&single, &candles).unwrap();
        assert_eq!(alone.net_total, row.report.net_total);
        assert_eq!(alone.fills, row.report.fills);
    }
    // Spacing changes the result, so the sweep is not just repeating one run.
    assert!(rows.iter().any(|r| r.report.fills != rows[0].report.fills));
}

#[test]
fn sweep_fails_on_any_invalid_combination_and_caps_its_size() {
    let candles = ticks(&[dec!(100), dec!(98)]);
    let base = params(|_| {});
    // 0.005 is below the 0.01 tick: the whole sweep must fail, not skip it.
    assert!(sweep(
        &base,
        &[dec!(1), dec!(0.005)],
        &[dec!(100)],
        &[3],
        &[3],
        &candles
    )
    .is_err());
    assert!(sweep(&base, &[], &[dec!(100)], &[3], &[3], &candles).is_err());
    let many: Vec<usize> = (1..=21).collect();
    assert!(sweep(&base, &[dec!(1)], &[dec!(100)], &many, &many, &candles).is_err());
    assert!(checked_sweep_combinations(usize::MAX, 2, 1, 1).is_err());
    assert!(checked_sweep_combinations(usize::MAX, 2, 0, 1).is_err());
}

#[test]
fn exit_floor_blocks_exits_below_average_entry_plus_the_margin() {
    let sells = |floor: Option<Decimal>, direction: GridDirection| {
        let mut p = params(|g| g.direction = direction);
        p.exit_floor_spacings = floor;
        let mut sim = Sim::new(&p, dec!(100), 0);
        // Long 2 at 103 or short 2 at 97, market back at 100.
        sim.size = if direction == GridDirection::Long {
            dec!(2)
        } else {
            dec!(-2)
        };
        sim.entry = if direction == GridDirection::Long {
            dec!(103)
        } else {
            dec!(97)
        };
        sim.maintain();
        let side = direction.closing_side();
        let mut exits: Vec<Decimal> = sim
            .orders
            .iter()
            .filter(|o| o.side == side)
            .map(|o| o.price)
            .collect();
        exits.sort();
        exits
    };
    // Without a floor the long exits sit at 101..103 although entry was 103.
    assert!(sells(None, GridDirection::Long)
        .iter()
        .any(|p| *p < dec!(103)));
    // Floor of 1 spacing: nothing below 104 survives, and the market is below it.
    assert!(sells(Some(dec!(1)), GridDirection::Long)
        .iter()
        .all(|p| *p >= dec!(104)));
    assert!(sells(Some(dec!(0)), GridDirection::Long)
        .iter()
        .all(|p| *p >= dec!(103)));
    // Short mirror: entry 97, floor 1 spacing means exits at or below 96.
    assert!(sells(None, GridDirection::Short)
        .iter()
        .any(|p| *p > dec!(97)));
    assert!(sells(Some(dec!(1)), GridDirection::Short)
        .iter()
        .all(|p| *p <= dec!(96)));
}

#[test]
fn exit_floor_never_realizes_a_loss_on_a_whipsaw() {
    // Long-only grid over a down-then-up path: with a zero floor every exit is at or above
    // the average entry, so realized PnL cannot be negative.
    let mut path = Vec::new();
    for i in 0..40 {
        path.push(dec!(100) - Decimal::from(i) / dec!(4));
    }
    for i in 0..40 {
        path.push(dec!(90) + Decimal::from(i) / dec!(8));
    }
    let mut p = params(|g| g.max_position_usdc = Some(dec!(800)));
    p.maker_fee_rate = Decimal::ZERO;
    let plain = run(&p, &ticks(&path)).unwrap();
    p.exit_floor_spacings = Some(Decimal::ZERO);
    let floored = run(&p, &ticks(&path)).unwrap();
    assert!(
        plain.realized_pnl < Decimal::ZERO,
        "setup should lose without a floor"
    );
    assert!(floored.realized_pnl >= Decimal::ZERO);
}

#[test]
fn prices_outside_the_rules_price_range_fail_loudly_instead_of_trading_nothing() {
    let mut p = params(|_| {});
    p.rules.max_price = dec!(100000);
    let error = run(&p, &ticks(&[dec!(118000), dec!(118100)])).unwrap_err();
    assert!(error.to_string().contains("价格范围"));
    p.rules.max_price = dec!(1000000);
    assert!(run(&p, &ticks(&[dec!(118000), dec!(118100)])).is_ok());
}

#[test]
fn invalid_input_is_rejected() {
    let good = ticks(&[dec!(100)]);
    assert!(run(&params(|_| {}), &[]).is_err());
    assert!(run(&params(|g| g.grid_interval = dec!(0.005)), &good).is_err());
    assert!(run(&params(|g| g.pause_on_max_position = true), &good).is_err());
    let mut negative_fee = params(|_| {});
    negative_fee.maker_fee_rate = dec!(-0.0001);
    assert!(run(&negative_fee, &good).is_err());
    let backwards = vec![Candle::tick(2, dec!(100)), Candle::tick(1, dec!(100))];
    assert!(run(&params(|_| {}), &backwards).is_err());

    // When a fill in the opposite direction crosses zero, entry resets to fill price.
    let p = params(|g| g.direction = GridDirection::Short);
    let mut sim = Sim::new(&p, dec!(100), 0);
    sim.size = dec!(1);
    sim.entry = dec!(95);
    sim.orders.push(BtOrder {
        side: OrderSide::Sell,
        price: dec!(105),
        qty: dec!(2),
        remainder: false,
    });
    sim.fill_at(OrderSide::Sell, dec!(105));
    assert_eq!(sim.size, dec!(-1));
    assert_eq!(sim.entry, dec!(105));
}

#[tokio::test]
async fn cli_rules_reject_invalid_fee_and_filter_overrides() {
    let base = BacktestArgs {
        strategy: StrategyArg::Grid,
        config_json: None,
        symbol: None,
        csv: None,
        interval: "1m".into(),
        days: 7,
        direction: DirectionArg::Long,
        grid_interval: vec![dec!(1)],
        amount: vec![dec!(100)],
        buy_window: vec![3],
        sell_window: vec![3],
        min_price: None,
        max_price: None,
        max_position: None,
        pause_on_max_position: false,
        cancel_opening_on_max_position: false,
        maker_fee: dec!(0.0002),
        taker_fee: dec!(0.0005),
        slippage_bps: dec!(2),
        funding_rate: Decimal::ZERO,
        capital: dec!(1000),
        tick_size: None,
        step_size: None,
        min_qty: None,
        min_notional: None,
        exit_floor: None,
        json: false,
    };
    assert!(load_rules(&BacktestArgs {
        maker_fee: dec!(-0.0001),
        ..base.clone()
    })
    .await
    .is_err());
    assert!(load_rules(&BacktestArgs {
        maker_fee: Decimal::ONE,
        ..base.clone()
    })
    .await
    .is_err());
    assert!(load_rules(&BacktestArgs {
        maker_fee: dec!(1.5),
        ..base.clone()
    })
    .await
    .is_err());
    assert!(load_rules(&BacktestArgs {
        min_qty: Some(Decimal::ZERO),
        ..base.clone()
    })
    .await
    .is_err());
    assert!(load_rules(&BacktestArgs {
        min_notional: Some(Decimal::ZERO),
        ..base.clone()
    })
    .await
    .is_err());
    assert!(load_rules(&BacktestArgs {
        symbol: Some("solusdc".into()),
        ..base.clone()
    })
    .await
    .is_err());
    assert!(fetch_klines("SOLUSDC&limit=1", "1m", 0, 60_000)
        .await
        .is_err());
    assert!(fetch_klines("SOLUSDC", "2m", 0, 60_000).await.is_err());
    assert!(fetch_klines("SOLUSDC", "1m", 60_000, 60_000).await.is_err());
    assert!(run_cli(&BacktestArgs {
        symbol: Some("SOLUSDC".into()),
        days: 0,
        ..base.clone()
    })
    .await
    .is_err());
    assert!(run_cli(&BacktestArgs {
        symbol: Some("SOLUSDC".into()),
        days: MAX_BACKTEST_DAYS + 1,
        ..base.clone()
    })
    .await
    .is_err());
    assert!(run_cli(&BacktestArgs {
        symbol: Some("SOLUSDC".into()),
        interval: "invalid".into(),
        ..base
    })
    .await
    .is_err());
    assert_eq!(format_funding_impact(dec!(12.34)), "-12.34");
    assert_eq!(format_funding_impact(dec!(-12.34)), "+12.34");
    assert_eq!(format_funding_impact(Decimal::ZERO), "0");
    let candle_at_end = Candle::tick(60_000, dec!(100));
    assert_eq!(
        next_kline_page_start(0, 1500, Some(&candle_at_end), 60_000).unwrap(),
        None
    );
    assert_eq!(
        next_kline_page_start(0, 1500, Some(&candle_at_end), 60_001).unwrap(),
        Some(60_001)
    );
}

#[tokio::test]
async fn offline_csv_backtest_supports_sub_ten_cent_pairs_and_validates_symbol_min_qty() {
    let args = BacktestArgs {
        strategy: StrategyArg::Grid,
        config_json: None,
        symbol: None,
        csv: None,
        interval: "1m".into(),
        days: 7,
        direction: DirectionArg::Long,
        grid_interval: vec![dec!(0.0005)],
        amount: vec![dec!(20)],
        buy_window: vec![3],
        sell_window: vec![3],
        min_price: None,
        max_price: None,
        max_position: None,
        pause_on_max_position: false,
        cancel_opening_on_max_position: false,
        maker_fee: dec!(0.0002),
        taker_fee: dec!(0.0005),
        slippage_bps: dec!(2),
        funding_rate: Decimal::ZERO,
        capital: dec!(200),
        tick_size: Some(dec!(0.0001)),
        step_size: Some(Decimal::ONE),
        min_qty: Some(Decimal::ONE),
        min_notional: None,
        exit_floor: None,
        json: false,
    };
    let rules = load_rules(&args).await.unwrap();
    assert_eq!(rules.min_price, dec!(0.0001));
    assert_eq!(rules.max_qty, dec!(1_000_000_000));
    let candles = parse_csv("time,price\n0,0.0200\n60000,0.0194\n120000,0.0201\n").unwrap();
    let report = run(
        &BacktestParams {
            grid: GridConfig {
                grid_interval: args.grid_interval[0],
                order_amount_usdc: args.amount[0],
                buy_window: args.buy_window[0],
                sell_window: args.sell_window[0],
                ..GridConfig::default()
            },
            rules,
            maker_fee_rate: args.maker_fee,
            funding_rate_8h: Decimal::ZERO,
            capital: args.capital,
            exit_floor_spacings: None,
        },
        &candles,
    )
    .unwrap();
    assert_eq!((report.buys, report.sells), (1, 1));
    assert!(report.realized_pnl > Decimal::ZERO);

    let micro = load_rules(&BacktestArgs {
        tick_size: Some(dec!(0.000001)),
        min_price: Some(dec!(0.0000005)),
        ..args.clone()
    })
    .await
    .unwrap();
    assert_eq!(micro.min_price, dec!(0.0000005));

    let exchange_rules = SymbolRules {
        max_qty: dec!(500),
        ..SymbolRules::default()
    };
    let err = apply_rule_overrides(
        exchange_rules,
        &BacktestArgs {
            symbol: Some("SOLUSDC".into()),
            min_qty: Some(dec!(501)),
            ..args
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("--min-qty 不能大于交易对规则上限"));
}

#[tokio::test]
async fn non_advancing_kline_pagination_cursor_is_rejected() {
    let stale = Candle::tick(60_000, dec!(100));
    let equal_err = next_kline_page_start(60_001, 1500, Some(&stale), 120_000).unwrap_err();
    assert!(equal_err.to_string().contains("K 线分页游标未推进"));
    let backwards_err = next_kline_page_start(70_000, 1500, Some(&stale), 120_000).unwrap_err();
    assert!(backwards_err.to_string().contains("K 线分页游标未推进"));

    let app = axum::Router::new().route(
        "/fapi/v1/klines",
        axum::routing::get(|| async {
            let page: Vec<_> = (0..1500)
                .map(|_| serde_json::json!([60_000_i64, "100", "101", "99", "100", "0", 119_999]))
                .collect();
            axum::Json(page)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/fapi/v1/klines", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let err = fetch_klines_from_url(&url, "SOLUSDC", "1m", 60_001, 120_000)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("K 线分页游标未推进"));
    server.abort();
}

#[test]
fn negative_funding_overflow_saturates_to_decimal_min_not_max() {
    let mut p = params(|_| {});
    p.maker_fee_rate = Decimal::ZERO;
    // Hold long 1.01 @ 99 across two 8h boundaries where each period's funding is ~ -5e28,
    // so checked_mul succeeds per period while cumulative funding overflows negatively.
    p.funding_rate_8h = dec!(-500_000_000_000_000_000_000_000_000);
    let eight_hours = FUNDING_PERIOD_MS;
    let candles = vec![
        Candle::tick(eight_hours - 60_000, dec!(100)),
        Candle::tick(eight_hours - 30_000, dec!(98.5)),
        Candle::tick(eight_hours + 60_000, dec!(99.5)),
        Candle::tick(2 * eight_hours + 60_000, dec!(99)),
    ];
    let report = run(&p, &candles).unwrap();
    assert_eq!(report.funding, Decimal::MIN);
    assert_eq!(report.net_realized, Decimal::MAX);
    assert_eq!(report.net_total, Decimal::MAX);

    p.funding_rate_8h = dec!(500_000_000_000_000_000_000_000_000);
    let positive_overflow = run(&p, &candles).unwrap();
    assert_eq!(positive_overflow.funding, Decimal::MAX);
    assert_eq!(positive_overflow.net_realized, Decimal::MIN);
    assert_eq!(positive_overflow.net_total, Decimal::MIN);
}

#[test]
fn run_with_curve_matches_report_and_tracks_curve_points() {
    let p = params(|g| {
        g.grid_interval = dec!(5);
        g.buy_window = 2;
        g.sell_window = 2;
    });
    let candles = vec![
        Candle {
            time_ms: 1_700_000_000_000,
            open: dec!(100),
            high: dec!(102),
            low: dec!(94),
            close: dec!(96),
        },
        Candle {
            time_ms: 1_700_000_060_000,
            open: dec!(96),
            high: dec!(103),
            low: dec!(95),
            close: dec!(101),
        },
        Candle {
            time_ms: 1_700_000_120_000,
            open: dec!(101),
            high: dec!(106),
            low: dec!(100),
            close: dec!(104),
        },
    ];
    let report = run(&p, &candles).unwrap();
    let output = run_with_curve(&p, &candles, DEFAULT_MAX_CURVE_POINTS).unwrap();
    assert_eq!(output.start_ms, candles[0].time_ms);
    assert_eq!(output.end_ms, candles[2].time_ms);
    assert_eq!(output.report.fills, report.fills);
    assert_eq!(output.report.net_total, report.net_total);
    assert_eq!(output.report.max_drawdown, report.max_drawdown);
    assert_eq!(output.curve.len(), 3);
    assert_eq!(output.curve[0].time_ms, candles[0].time_ms);
    let last = output.curve.last().unwrap();
    assert_eq!(last.time_ms, candles[2].time_ms);
    assert_eq!(last.price, candles[2].close);
    assert_eq!(last.net_total, output.report.net_total);
    assert_eq!(last.realized_net, output.report.net_realized);
    assert_eq!(last.unrealized_pnl, output.report.unrealized_pnl);
}

#[test]
fn downsample_curve_preserves_extremes_endpoints_and_pause_marker() {
    let points: Vec<BacktestCurvePoint> = (0..50)
        .map(|idx| {
            let net_total = match idx {
                12 => dec!(100),
                27 => dec!(-15),
                _ => Decimal::from(idx - 5),
            };
            let drawdown = if idx == 27 {
                dec!(55)
            } else if idx == 33 {
                dec!(10)
            } else {
                dec!(2)
            };
            BacktestCurvePoint {
                time_ms: idx * 60_000,
                price: dec!(100) + Decimal::from(idx),
                net_total,
                realized_net: net_total,
                unrealized_pnl: Decimal::ZERO,
                drawdown,
                drawdown_pct: drawdown / dec!(10),
                position_notional: dec!(100),
            }
        })
        .collect();
    let sampled = downsample_curve(points, 10, Some(33 * 60_000));
    assert_eq!(sampled.len(), 10);
    assert_eq!(sampled.first().unwrap().time_ms, 0);
    assert_eq!(sampled.last().unwrap().time_ms, 49 * 60_000);
    assert!(sampled.iter().any(|p| p.time_ms == 12 * 60_000));
    assert!(sampled.iter().any(|p| p.time_ms == 27 * 60_000));
    assert!(sampled.iter().any(|p| p.time_ms == 33 * 60_000));
    for pair in sampled.windows(2) {
        assert!(pair[0].time_ms < pair[1].time_ms);
    }
}

#[tokio::test]
async fn estimate_kline_count_and_bounded_fetch_enforce_candle_limits() {
    assert_eq!(estimate_kline_count("1m", 1), Some(1440));
    assert_eq!(estimate_kline_count("5m", 7), Some(2016));
    assert_eq!(estimate_kline_count("1h", 30), Some(720));
    assert_eq!(estimate_kline_count("invalid", 7), None);

    let app = axum::Router::new().route(
        "/fapi/v1/klines",
        axum::routing::get(|| async {
            let page: Vec<_> = (0..5)
                .map(|i| {
                    serde_json::json!([
                        1_700_000_000_000_i64 + i * 60_000,
                        "100",
                        "101",
                        "99",
                        "100",
                        "0",
                        1_700_000_059_999_i64 + i * 60_000
                    ])
                })
                .collect();
            axum::Json(page)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/fapi/v1/klines", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let err = fetch_klines_from_url_bounded(
        &url,
        "BTCUSDC",
        "1m",
        1_700_000_000_000,
        1_700_000_300_000,
        4,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("K 线数量超过上限 (4)"));
    server.abort();
}

fn martingale_params(
    configure: impl FnOnce(&mut crate::config::MartingaleConfig),
) -> MartingaleBacktestParams {
    let mut cfg = crate::config::MartingaleConfig {
        base_order_usdc: dec!(100),
        safety_order_usdc: dec!(100),
        max_safety_orders: 3,
        price_deviation_pct: dec!(2),
        step_scale: dec!(1),
        volume_scale: dec!(2),
        active_safety_window: 3,
        take_profit_pct: dec!(1.5),
        trailing_tp_callback_pct: None,
        stop_loss_pct: Some(dec!(12)),
        auto_restart: true,
        stop_after_stop_loss: true,
        entry_rsi: None,
        trend_ema_filter: None,
        stop_loss_cooldown_bars: 0,
        base_order_type: crate::config::MartingaleBaseOrderType::Market,
        post_only_safety: true,
        max_position_usdc: None,
        min_liquidation_distance_pct: None,
        direction: GridDirection::Long,
    };
    configure(&mut cfg);
    MartingaleBacktestParams {
        config: cfg,
        rules: SymbolRules::default(),
        maker_fee_rate: dec!(0.0002),
        taker_fee_rate: dec!(0.0005),
        slippage_bps: dec!(2),
        funding_rate_8h: Decimal::ZERO,
        capital: dec!(1000),
    }
}

#[test]
fn martingale_backtest_replays_safety_fills_tp_buy_hold_and_sweep() {
    // 100 base -> dips to 98 (SO1) & 96 (SO2) -> rebounds to 101 TP -> auto_restart next round.
    let candles = vec![
        Candle {
            time_ms: 0,
            open: dec!(100),
            high: dec!(100),
            low: dec!(100),
            close: dec!(100),
        },
        Candle {
            time_ms: 60_000,
            open: dec!(100),
            high: dec!(100),
            low: dec!(95.5),
            close: dec!(96),
        },
        Candle {
            time_ms: 120_000,
            open: dec!(96),
            high: dec!(101.5),
            low: dec!(96),
            close: dec!(101),
        },
    ];
    let p = martingale_params(|_| {});
    let out = run_martingale_with_curve(&p, &candles, 50).unwrap();
    assert!(out.report.rounds_or_trades >= 1);
    assert!(out.report.realized_pnl > Decimal::ZERO);
    assert!(out.report.total_maker_fees > Decimal::ZERO);
    assert!(out.report.total_taker_fees > Decimal::ZERO);
    assert_eq!(out.report.win_rate, dec!(100));
    assert_eq!(out.report.buy_hold_return_pct, dec!(1));
    assert!(out.report.buy_hold_max_drawdown_pct > Decimal::ZERO);

    // Sweep generates valid matrix rows and enforces combination limit.
    let rows = sweep_martingale(
        &p,
        &MartingaleSweepInput {
            price_deviation_pct: vec![dec!(1.5), dec!(2)],
            step_scale: vec![dec!(1)],
            volume_scale: vec![dec!(1.5)],
            take_profit_pct: vec![dec!(1), dec!(1.5)],
        },
        &candles,
    )
    .unwrap();
    assert_eq!(rows.len(), 4);

    let too_many = sweep_martingale(
        &p,
        &MartingaleSweepInput {
            price_deviation_pct: vec![dec!(1), dec!(1.5), dec!(2), dec!(2.5), dec!(3)],
            step_scale: vec![dec!(1), dec!(1.2), dec!(1.5)],
            volume_scale: vec![dec!(1), dec!(1.5)],
            take_profit_pct: vec![dec!(1), dec!(1.5)],
        },
        &candles,
    );
    assert!(too_many.is_err());
}

#[test]
fn martingale_backtest_stop_loss_and_rsi_filter_work() {
    // Hard stop loss hits at 88 when stop_loss_pct=12% from base 100.
    let sl_candles = ticks(&[dec!(100), dec!(98), dec!(96), dec!(87)]);
    let sl_p = martingale_params(|c| {
        c.stop_after_stop_loss = true;
    });
    let sl_out = run_martingale_with_curve(&sl_p, &sl_candles, 50).unwrap();
    assert_eq!(sl_out.report.stop_loss_hits, 1);
    assert!(sl_out.report.paused_at_ms.is_some());
    assert!(sl_out.report.realized_pnl < Decimal::ZERO);

    // Monotonic rally keeps RSI high so entry_rsi <= 30 blocks opening any round.
    let rally: Vec<Candle> = (0..25)
        .map(|i| Candle::tick(i as i64 * 60_000, dec!(100) + Decimal::from(i)))
        .collect();
    let rsi_p = martingale_params(|c| {
        c.entry_rsi = Some(crate::config::RsiFilterConfig {
            interval: "1m".into(),
            period: 5,
            threshold: dec!(30),
        });
    });
    let rsi_out = run_martingale_with_curve(&rsi_p, &rally, 50).unwrap();
    assert_eq!(rsi_out.report.fills, 0);
}

#[test]
fn trend_backtest_replays_donchian_dual_ema_supertrend_buy_hold_and_sweep() {
    use crate::config::{TrendConfig, TrendDirectionMode, TrendSizingMode, TrendTemplateConfig};

    // 1. Donchian breakout & exit + Buy&Hold + sweep
    let donchian_candles: Vec<Candle> = [
        dec!(100),
        dec!(101),
        dec!(100),
        dec!(105),
        dec!(108),
        dec!(110),
        dec!(102),
        dec!(97),
    ]
    .iter()
    .enumerate()
    .map(|(i, &px)| Candle {
        time_ms: i as i64 * 60_000,
        open: px,
        high: px + dec!(1),
        low: px - dec!(1),
        close: px,
    })
    .collect();

    let base = TrendBacktestParams {
        config: TrendConfig {
            direction: TrendDirectionMode::Both,
            kline_interval: "1m".into(),
            template: TrendTemplateConfig::Donchian {
                entry_period: 2,
                exit_period: 2,
                filter_ema_period: None,
            },
            sizing: TrendSizingMode::FixedNotional {
                order_usdc: dec!(200),
            },
            atr_period: 2,
            stop_atr_mult: Some(dec!(2)),
            trailing_activation_pct: Some(dec!(2)),
            trailing_callback_pct: Some(dec!(2)),
            trailing_atr_mult: None,
            sl_update_debounce_pct: dec!(0.2),
            max_position_usdc: Some(dec!(1000)),
            min_liquidation_distance_pct: None,
            adx_filter: None,
        },
        rules: SymbolRules::default(),
        taker_fee_rate: dec!(0.0005),
        slippage_bps: dec!(2),
        funding_rate_8h: Decimal::ZERO,
        capital: dec!(1000),
    };
    let out = run_trend_with_curve(&base, &donchian_candles, 50).unwrap();
    assert!(out.report.fills >= 2);
    assert!(out.report.total_taker_fees > Decimal::ZERO);
    assert_eq!(out.report.total_maker_fees, Decimal::ZERO);
    assert_eq!(out.report.buy_hold_return_pct, dec!(-3));

    // DualEma and Supertrend also run cleanly over a trend->reversal wave.
    let wave_candles: Vec<Candle> = (0..18)
        .map(|i| {
            let px = if i < 6 {
                dec!(100) - Decimal::from(i)
            } else if i < 12 {
                dec!(95) + Decimal::from((i - 5) * 4)
            } else {
                dec!(119) - Decimal::from((i - 11) * 4)
            };
            Candle {
                time_ms: i as i64 * 60_000,
                open: px,
                high: px + dec!(1),
                low: px - dec!(1),
                close: px,
            }
        })
        .collect();

    let mut ema_p = base.clone();
    ema_p.config.template = TrendTemplateConfig::DualEma {
        fast_period: 2,
        slow_period: 5,
        min_spread_pct: dec!(0.1),
        cooldown_bars: 1,
    };
    let ema_out = run_trend_with_curve(&ema_p, &wave_candles, 50).unwrap();
    assert!(ema_out.report.fills >= 2);

    let mut st_p = base.clone();
    st_p.config.template = TrendTemplateConfig::Supertrend {
        atr_period: 3,
        multiplier: dec!(1.5),
        stop_mode: crate::config::SupertrendStopMode::TighterOfBoth,
    };
    let st_out = run_trend_with_curve(&st_p, &wave_candles, 50).unwrap();
    assert!(st_out.report.fills >= 2);

    // Sweep generates sorted rows and rejects > 24 combinations.
    let sweep_rows = sweep_trend(
        &base,
        &TrendSweepInput {
            primary_periods: vec![2, 3],
            secondary_params: vec![dec!(2)],
            stop_atr_mults: vec![dec!(2), dec!(2.5)],
            trailing_atr_mults: vec![],
        },
        &wave_candles,
    )
    .unwrap();
    assert_eq!(sweep_rows.len(), 4);
    assert!(sweep_rows[0].report.net_total >= sweep_rows[3].report.net_total);

    let too_many = sweep_trend(
        &base,
        &TrendSweepInput {
            primary_periods: vec![2, 3, 4, 5, 6],
            secondary_params: vec![dec!(2), dec!(3), dec!(4)],
            stop_atr_mults: vec![dec!(2), dec!(2.5)],
            trailing_atr_mults: vec![],
        },
        &wave_candles,
    );
    assert!(too_many.is_err());
}

#[test]
fn martingale_backtest_trend_ema_filter_and_stop_loss_cooldown() {
    // 1. 15m downtrend candles with 1h EMA(5): EMA warms up during decline and stays above price -> 0 fills.
    let mut candles_15m = Vec::new();
    for i in 0..48 {
        let px = dec!(200) - Decimal::from(i);
        candles_15m.push(Candle::tick(i as i64 * 900_000, px));
    }
    let ema_p = martingale_params(|c| {
        c.trend_ema_filter = Some(crate::config::TrendEmaFilterConfig {
            interval: "1h".into(),
            period: 5,
        });
    });
    let downtrend_out = run_martingale_with_curve(&ema_p, &candles_15m, 50).unwrap();
    assert_eq!(downtrend_out.report.fills, 0);

    // Reversal above 1h EMA(5) permits opening once closed 1h EMA < price.
    for i in 48..72 {
        let px = dec!(152) + Decimal::from((i - 47) * 4);
        candles_15m.push(Candle::tick(i as i64 * 900_000, px));
    }
    let recovery_out = run_martingale_with_curve(&ema_p, &candles_15m, 50).unwrap();
    assert!(recovery_out.report.buys >= 1);

    // 2. Post-SL cooldown delays re-entry by N closed bars when stop_after_stop_loss = false.
    let sl_candles = vec![
        Candle::tick(0, dec!(100)),
        Candle {
            time_ms: 60_000,
            open: dec!(100),
            high: dec!(100),
            low: dec!(85),
            close: dec!(86), // SL triggers on bar 1 (base 100 -> SL 88)
        },
        Candle::tick(120_000, dec!(86)), // cooldown bar 1 (2 -> 1)
        Candle::tick(180_000, dec!(86)), // cooldown bar 2 (1 -> 0) -> opens round 2 at close
    ];
    let cd_p = martingale_params(|c| {
        c.stop_after_stop_loss = false;
        c.stop_loss_cooldown_bars = 2;
        c.stop_loss_pct = Some(dec!(12));
    });
    let no_cd_p = martingale_params(|c| {
        c.stop_after_stop_loss = false;
        c.stop_loss_cooldown_bars = 0;
        c.stop_loss_pct = Some(dec!(12));
    });
    let with_cd = run_martingale_with_curve(&cd_p, &sl_candles, 50).unwrap();
    let without_cd = run_martingale_with_curve(&no_cd_p, &sl_candles, 50).unwrap();
    // Without cooldown: round 2 opens right after SL on bar 1 close; with cooldown=2 it skips bar 1 close & bar 2 close and opens on bar 3 close.
    // Even clearer: over 2 candles ([bar 0, bar 1 SL]), with cooldown=2 buys only round 1, without cooldown buys round 2 too!
    let with_cd_short = run_martingale_with_curve(&cd_p, &sl_candles[..3], 50).unwrap();
    let without_cd_short = run_martingale_with_curve(&no_cd_p, &sl_candles[..3], 50).unwrap();
    assert_eq!(with_cd_short.report.stop_loss_hits, 1);
    assert!(with_cd_short.report.final_position.is_zero());
    assert!(!without_cd_short.report.final_position.is_zero());
    assert!(!with_cd.report.final_position.is_zero());
    assert!(!without_cd.report.final_position.is_zero());
}

#[test]
fn martingale_backtest_accounts_base_fee_gap_sl_slippage_and_cancellation() {
    use std::sync::atomic::AtomicBool;

    // 1. Base-order taker fee must be counted in round net PnL (a tiny TP that fails to cover
    // entry + exit fees must NOT count as a winning round).
    let mut fee_p = martingale_params(|c| {
        c.take_profit_pct = dec!(0.05); // +0.05% gross < 0.05% taker + 0.02% maker fees
        c.stop_loss_pct = None;
        c.auto_restart = false;
    });
    fee_p.maker_fee_rate = dec!(0.0002);
    fee_p.taker_fee_rate = dec!(0.005); // 0.5% entry fee ensures net_round_pnl < 0
    fee_p.slippage_bps = Decimal::ZERO;
    let candles = vec![
        Candle::tick(0, dec!(100)),
        Candle {
            time_ms: 60_000,
            open: dec!(100),
            high: dec!(100.20),
            low: dec!(100),
            close: dec!(100.10),
        },
    ];
    let fee_out = run_martingale_with_curve(&fee_p, &candles, 50).unwrap();
    assert_eq!(fee_out.report.rounds_or_trades, 1);
    assert!(fee_out.report.net_realized < Decimal::ZERO);
    assert_eq!(fee_out.report.win_rate, Decimal::ZERO);

    // 2. Gap-down open below stop-loss fills at the gapped open price rather than the better SL price.
    let mut gap_p = martingale_params(|c| {
        c.stop_loss_pct = Some(dec!(10)); // SL = 90
        c.stop_after_stop_loss = true;
        c.max_safety_orders = 1;
        c.active_safety_window = 1;
        c.price_deviation_pct = dec!(5);
        c.max_position_usdc = Some(dec!(105)); // cap at base order only
    });
    gap_p.maker_fee_rate = Decimal::ZERO;
    gap_p.taker_fee_rate = Decimal::ZERO;
    gap_p.slippage_bps = Decimal::ZERO;
    let gap_candles = vec![
        Candle::tick(0, dec!(100)),
        Candle {
            time_ms: 60_000,
            open: dec!(80), // gapped below SL=90
            high: dec!(81),
            low: dec!(79),
            close: dec!(80),
        },
    ];
    let gap_out = run_martingale_with_curve(&gap_p, &gap_candles, 50).unwrap();
    assert_eq!(gap_out.report.stop_loss_hits, 1);
    // Qty = 1 at 100, stopped at 80 => realized_pnl == -20 (NOT -10).
    assert_eq!(gap_out.report.realized_pnl, dec!(-20));

    // 3. Cancellation token aborts promptly.
    let cancelled = AtomicBool::new(true);
    let err = run_martingale_with_curve_cancelable(&gap_p, &gap_candles, 50, Some(&cancelled));
    assert!(err.is_err());
}

#[test]
fn trend_backtest_trailing_exit_is_not_counted_as_stop_loss_and_supports_cancel() {
    use std::sync::atomic::AtomicBool;

    let mut p = TrendBacktestParams {
        config: crate::config::TrendConfig {
            direction: crate::config::TrendDirectionMode::Long,
            kline_interval: "5m".into(),
            template: crate::config::TrendTemplateConfig::Donchian {
                entry_period: 3,
                exit_period: 2,
                filter_ema_period: None,
            },
            sizing: crate::config::TrendSizingMode::FixedNotional {
                order_usdc: dec!(100),
            },
            atr_period: 2,
            stop_atr_mult: Some(dec!(5.0)),
            trailing_activation_pct: Some(dec!(2.0)),
            trailing_callback_pct: Some(dec!(1.0)),
            trailing_atr_mult: None,
            sl_update_debounce_pct: dec!(0.1),
            max_position_usdc: Some(dec!(1000)),
            min_liquidation_distance_pct: None,
            adx_filter: None,
        },
        rules: SymbolRules::default(),
        taker_fee_rate: Decimal::ZERO,
        slippage_bps: Decimal::ZERO,
        funding_rate_8h: Decimal::ZERO,
        capital: dec!(1000),
    };
    let candles = vec![
        Candle {
            time_ms: 0,
            open: dec!(100),
            high: dec!(101),
            low: dec!(99),
            close: dec!(100),
        },
        Candle {
            time_ms: 300_000,
            open: dec!(100),
            high: dec!(101),
            low: dec!(99),
            close: dec!(100),
        },
        Candle {
            time_ms: 600_000,
            open: dec!(100),
            high: dec!(101),
            low: dec!(99),
            close: dec!(100),
        },
        // Breakout above Donchian(3)=101 -> enters long at close=105
        Candle {
            time_ms: 900_000,
            open: dec!(100),
            high: dec!(106),
            low: dec!(100),
            close: dec!(105),
        },
        // Rallies to 112 (+6.6% > 2% activation -> trailing stop ~ 110.88), then pulls back to 109
        Candle {
            time_ms: 1_200_000,
            open: dec!(105),
            high: dec!(112),
            low: dec!(105),
            close: dec!(112),
        },
        Candle {
            time_ms: 1_500_000,
            open: dec!(112),
            high: dec!(112),
            low: dec!(108),
            close: dec!(109),
        },
    ];
    let out = run_trend_with_curve(&p, &candles, 50).unwrap();
    assert_eq!(out.report.rounds_or_trades, 1);
    assert!(out.report.realized_pnl > Decimal::ZERO);
    assert_eq!(
        out.report.stop_loss_hits, 0,
        "trailing take-profit exit must not inflate stop_loss_hits"
    );

    // Cancellation token aborts promptly.
    let cancelled = AtomicBool::new(true);
    p.capital = dec!(1000);
    assert!(run_trend_with_curve_cancelable(&p, &candles, 50, Some(&cancelled)).is_err());

    // SupertrendBand ratchets current_sl on closed bars and exits profitably on intraday wick
    // without inflating stop_loss_hits.
    use crate::config::{TrendConfig, TrendDirectionMode, TrendSizingMode, TrendTemplateConfig};
    let st_band_params = TrendBacktestParams {
        config: TrendConfig {
            direction: TrendDirectionMode::Long,
            kline_interval: "1h".into(),
            template: TrendTemplateConfig::Supertrend {
                atr_period: 2,
                multiplier: dec!(1.5),
                stop_mode: crate::config::SupertrendStopMode::SupertrendBand,
            },
            sizing: TrendSizingMode::FixedNotional {
                order_usdc: dec!(200),
            },
            atr_period: 2,
            stop_atr_mult: Some(dec!(3.0)),
            trailing_activation_pct: None,
            trailing_callback_pct: None,
            trailing_atr_mult: None,
            sl_update_debounce_pct: dec!(0.3),
            max_position_usdc: Some(dec!(1000)),
            min_liquidation_distance_pct: None,
            adx_filter: None,
        },
        rules: SymbolRules::default(),
        taker_fee_rate: dec!(0.0005),
        slippage_bps: Decimal::ZERO,
        funding_rate_8h: Decimal::ZERO,
        capital: dec!(1000),
    };
    let st_candles = vec![
        Candle {
            time_ms: 60_000,
            open: dec!(102),
            high: dec!(104),
            low: dec!(100),
            close: dec!(100),
        },
        Candle {
            time_ms: 120_000,
            open: dec!(100),
            high: dec!(100),
            low: dec!(96),
            close: dec!(97),
        },
        Candle {
            time_ms: 180_000,
            open: dec!(97),
            high: dec!(109),
            low: dec!(97),
            close: dec!(108),
        },
        Candle {
            time_ms: 240_000,
            open: dec!(108),
            high: dec!(118),
            low: dec!(108),
            close: dec!(117),
        },
        Candle {
            time_ms: 300_000,
            open: dec!(117),
            high: dec!(127),
            low: dec!(117),
            close: dec!(126),
        },
        Candle {
            time_ms: 360_000,
            open: dec!(126),
            high: dec!(134),
            low: dec!(126),
            close: dec!(133),
        },
        // Intraday wick drops to 112 (above initial SL ~91, below ratcheted Supertrend band >115),
        // then closes back at 130 so close-only without band ratchet would NOT have exited here!
        Candle {
            time_ms: 420_000,
            open: dec!(133),
            high: dec!(133),
            low: dec!(112),
            close: dec!(130),
        },
    ];
    let st_band_out = run_trend_with_curve(&st_band_params, &st_candles, 50).unwrap();
    assert_eq!(st_band_out.report.rounds_or_trades, 1);
    assert!(st_band_out.report.final_position.is_zero());
    assert!(st_band_out.report.realized_pnl > Decimal::ZERO);
    assert_eq!(
        st_band_out.report.stop_loss_hits, 0,
        "profitable ratcheted Supertrend band exit must not count as a stop_loss_hit"
    );
}
