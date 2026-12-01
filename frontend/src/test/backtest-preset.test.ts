import { describe, expect, it } from 'vitest';
import {
  backtestPresetFilename,
  buildBacktestStrategyPreset,
  parseBacktestStrategyPreset,
} from '../lib/backtestPreset';
import { defaultMartingaleConfig } from '../lib/martingalePreview';
import { defaultTrendConfig } from '../lib/trendPreview';

describe('backtestPreset import/export helpers', () => {
  it('round-trips Grid preset including playback parameters and filename', () => {
    const preset = buildBacktestStrategyPreset({
      strategyType: 'grid',
      symbol: 'btcusdc',
      backtest: {
        interval: '15m',
        days: 30,
        capital: '1500',
        maker_fee_pct: '0.02',
        taker_fee_pct: '0.05',
        slippage_bps: '2',
        funding_rate_pct: '-0.01',
      },
      gridConfig: {
        direction: 'LONG',
        grid_interval: '25',
        order_amount_usdc: '100',
        buy_window: 4,
        sell_window: 4,
        min_price: '60000',
        max_price: '70000',
        max_position_usdc: '1200',
        pause_on_max_position: true,
        cancel_opening_on_max_position: false,
      },
      exportedAt: '2026-12-01T06:00:00.000Z',
    });

    expect(preset.symbol).toBe('BTCUSDC');
    const filename = backtestPresetFilename(preset, new Date('2026-12-01T06:07:08'));
    expect(filename).toBe('backtest-BTCUSDC-grid-20261201-060708.json');

    const parsed = parseBacktestStrategyPreset(JSON.stringify(preset));
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.data.strategy_type).toBe('grid');
    expect(parsed.data.symbol).toBe('BTCUSDC');
    expect(parsed.data.backtest).toEqual(preset.backtest);
    expect(parsed.data.prefill).toMatchObject({
      strategy_type: 'grid',
      symbol: 'BTCUSDC',
      direction: 'LONG',
      grid_interval: '25',
      order_amount_usdc: '100',
      buy_window: 4,
      sell_window: 4,
      min_price: '60000',
      max_price: '70000',
      max_position_usdc: '1200',
      pause_on_max_position: true,
      cancel_opening_on_max_position: false,
    });
  });

  it('round-trips Martingale preset with RSI, Trend EMA filter, and SL cooldown', () => {
    const mg = {
      ...defaultMartingaleConfig('LONG'),
      base_order_usdc: '50',
      safety_order_usdc: '50',
      entry_rsi: { interval: '15m', period: 14, threshold: '35' },
      trend_ema_filter: { interval: '1h', period: 50 },
      stop_loss_cooldown_bars: 6,
    };
    const preset = buildBacktestStrategyPreset({
      strategyType: 'martingale',
      symbol: 'ETHUSDC',
      backtest: { interval: '1h', days: 90, capital: '1000' },
      martingaleConfig: mg,
    });

    const parsed = parseBacktestStrategyPreset(JSON.stringify(preset));
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.data.strategy_type).toBe('martingale');
    expect(parsed.data.prefill.martingale_config).toEqual(mg);
    expect(parsed.data.backtest).toEqual({ interval: '1h', days: 90, capital: '1000' });
  });

  it('round-trips CTA Trend presets across templates and sizing modes', () => {
    const trend = {
      ...defaultTrendConfig('BOTH'),
      kline_interval: '4h',
      template: {
        template: 'dual_ema' as const,
        fast_period: 12,
        slow_period: 26,
        min_spread_pct: '0.2',
        cooldown_bars: 2,
      },
      sizing: {
        mode: 'fixed_risk_atr' as const,
        risk_usdc: '20',
        atr_period: 14,
        stop_atr_mult: '2.5',
        max_position_usdc: '1000',
      },
      adx_filter: { period: 14, min_adx: '22' },
    };
    const preset = buildBacktestStrategyPreset({
      strategyType: 'trend',
      symbol: 'SOLUSDC',
      backtest: { interval: '4h', days: 90, capital: '1000' },
      trendConfig: trend,
    });

    const parsed = parseBacktestStrategyPreset(JSON.stringify(preset));
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.data.strategy_type).toBe('trend');
    expect(parsed.data.prefill.trend_config).toEqual(trend);
  });

  it('infers strategy_type and coerces finite numeric fields cleanly', () => {
    const raw = JSON.stringify({
      symbol: 'solusdc',
      backtest: { interval: '1h', days: 30, capital: 1000 },
      martingale_config: {
        direction: 'LONG',
        base_order_usdc: 40,
        safety_order_usdc: 40,
        max_safety_orders: 5,
        price_deviation_pct: 2,
        step_scale: 1.3,
        volume_scale: 1.25,
        active_safety_window: 3,
        take_profit_pct: 1.5,
        stop_loss_pct: 22,
        trend_ema_filter: { interval: '1h', period: 50 },
        stop_loss_cooldown_bars: 4,
      },
    });
    const parsed = parseBacktestStrategyPreset(raw);
    expect(parsed.ok).toBe(true);
    if (!parsed.ok) return;
    expect(parsed.data.strategy_type).toBe('martingale');
    expect(parsed.data.symbol).toBe('SOLUSDC');
    expect(parsed.data.prefill.martingale_config?.base_order_usdc).toBe('40');
    expect(parsed.data.prefill.martingale_config?.step_scale).toBe('1.3');
  });

  it('rejects malformed JSON, unsupported versions, and invalid strategy bounds', () => {
    expect(parseBacktestStrategyPreset('').ok).toBe(false);
    expect(parseBacktestStrategyPreset('{bad json').ok).toBe(false);
    expect(parseBacktestStrategyPreset('[]').ok).toBe(false);

    const badVersion = parseBacktestStrategyPreset(JSON.stringify({ schema_version: 99, strategy_type: 'grid' }));
    expect(badVersion.ok).toBe(false);

    const badMartingaleSl = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'martingale',
      martingale_config: {
        ...defaultMartingaleConfig('LONG'),
        stop_loss_pct: '5',
      },
    }));
    expect(badMartingaleSl.ok).toBe(false);

    const badTrendAdx = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'trend',
      trend_config: {
        ...defaultTrendConfig('BOTH'),
        adx_filter: { period: 1, min_adx: '20' },
      },
    }));
    expect(badTrendAdx.ok).toBe(false);

    const badDonchianExit = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'trend',
      trend_config: {
        ...defaultTrendConfig('BOTH'),
        template: { template: 'donchian', entry_period: 10, exit_period: 20, filter_ema_period: null },
      },
    }));
    expect(badDonchianExit.ok).toBe(false);

    const badGridPolicy = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'grid',
      grid_config: {
        direction: 'LONG',
        grid_interval: '1',
        order_amount_usdc: '100',
        buy_window: 3,
        sell_window: 3,
        min_price: '200',
        max_price: '100',
        max_position_usdc: '1000',
        pause_on_max_position: true,
        cancel_opening_on_max_position: false,
      },
    }));
    expect(badGridPolicy.ok).toBe(false);

    const validThreeYear = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'trend',
      symbol: 'ETHUSDC',
      backtest: { interval: '1h', days: 1095, capital: '1000' },
      trend_config: defaultTrendConfig('BOTH'),
    }));
    expect(validThreeYear.ok).toBe(true);

    const tooManyDays = parseBacktestStrategyPreset(JSON.stringify({
      schema_version: 1,
      strategy_type: 'trend',
      symbol: 'ETHUSDC',
      backtest: { interval: '1d', days: 1826, capital: '1000' },
      trend_config: { ...defaultTrendConfig('BOTH'), kline_interval: '1d' },
    }));
    expect(tooManyDays.ok).toBe(false);
  });
});
