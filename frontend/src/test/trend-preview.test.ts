import { describe, expect, it } from 'vitest';
import { buildTrendPreview, defaultTrendConfig, hasDynamicStopUpdates, validateTrendConfig } from '../lib/trendPreview';

describe('trendPreview decimal sizing & ATR stop loss', () => {
  it('computes fixed_notional quantity, ATR stop distance and Long/Short/Both stop prices', () => {
    const cfg = {
      ...defaultTrendConfig('BOTH'),
      sizing: { mode: 'fixed_notional' as const, order_usdc: '250' },
      stop_atr_mult: '2.5',
      trailing_activation_pct: '1.5',
      trailing_callback_pct: '1.0',
      sl_update_debounce_pct: '0.2',
    };
    const res = buildTrendPreview({
      referencePrice: '100',
      sampleAtr: '2',
      config: cfg,
      leverage: 10,
      tickSize: '0.01',
      stepSize: '0.01',
    });
    expect(res.errors).toEqual([]);
    expect(res.atrEstimated).toBe(false);
    expect(res.quantity).toBe('2.5');
    expect(res.notionalUsdc).toBe('250');
    // stop_dist = 2 * 2.5 = 5 -> Long 95, Short 105, dist pct 5%
    expect(res.stopDistance).toBe('5');
    expect(res.stopDistancePct).toBe('5');
    expect(res.longStopPrice).toBe('95');
    expect(res.shortStopPrice).toBe('105');
    expect(res.maxLossUsdc).toBe('12.5');
    expect(res.estimatedInitialMargin).toBe('25');
  });

  it('computes fixed_risk_atr sizing and clamps against max_position_usdc', () => {
    const cfg = {
      ...defaultTrendConfig('LONG'),
      sizing: {
        mode: 'fixed_risk_atr' as const,
        risk_usdc: '50',
        atr_period: 14,
        stop_atr_mult: '2',
        max_position_usdc: '600',
      },
      max_position_usdc: '500',
      stop_atr_mult: '2',
    };
    // atr=1 -> stop_dist=2 -> risk 50 / 2 = 25 qty -> 2500 notional, clamped to 500 -> 5 qty
    const res = buildTrendPreview({
      referencePrice: '100',
      sampleAtr: '1',
      config: cfg,
      tickSize: '0.01',
      stepSize: '0.01',
    });
    expect(res.errors).toEqual([]);
    expect(res.notionalUsdc).toBe('500');
    expect(res.quantity).toBe('5');
  });

  it('validates DualEma fast < slow and invalid intervals', () => {
    const cfg = {
      ...defaultTrendConfig('LONG'),
      kline_interval: '7m',
      template: {
        template: 'dual_ema' as const,
        fast_period: 30,
        slow_period: 20,
        min_spread_pct: '0.1',
        cooldown_bars: 1,
      },
    };
    const errors = validateTrendConfig(cfg);
    expect(errors.some(e => e.includes('K 线周期'))).toBe(true);
    expect(errors.some(e => e.includes('慢线 EMA 周期必须大于快线'))).toBe(true);
  });

  it('exposes 1h + ADX(14, 20) defaults and validates adx_filter', () => {
    const def = defaultTrendConfig();
    expect(def.direction).toBe('BOTH');
    expect(def.kline_interval).toBe('1h');
    expect(def.adx_filter).toEqual({ period: 14, min_adx: '20' });
    expect(validateTrendConfig(def)).toEqual([]);

    const badAdx = {
      ...def,
      adx_filter: { period: 1, min_adx: '120' },
    };
    const errors = validateTrendConfig(badAdx);
    expect(errors.some(e => e.includes('ADX 周期'))).toBe(true);
    expect(errors.some(e => e.includes('ADX 最小趋势强度阈值'))).toBe(true);
  });

  it('aligns Donchian exit_period bounds (1..=entry_period) with backend', () => {
    const validOne = {
      ...defaultTrendConfig('LONG'),
      template: { template: 'donchian' as const, entry_period: 20, exit_period: 1, filter_ema_period: null },
    };
    expect(validateTrendConfig(validOne)).toEqual([]);

    const badExitGtEntry = {
      ...defaultTrendConfig('LONG'),
      template: { template: 'donchian' as const, entry_period: 10, exit_period: 20, filter_ema_period: null },
    };
    expect(validateTrendConfig(badExitGtEntry).some(e => e.includes('1 与入场周期之间'))).toBe(true);
  });

  it('uses Supertrend multiplier for supertrend_band and tighter_of_both stop previews', () => {
    const bandOnlyCfg = {
      ...defaultTrendConfig('LONG'),
      template: {
        template: 'supertrend' as const,
        atr_period: 10,
        multiplier: '3.0',
        stop_mode: 'supertrend_band' as const,
      },
      sizing: { mode: 'fixed_notional' as const, order_usdc: '200' },
      stop_atr_mult: null,
      trailing_activation_pct: null,
      trailing_callback_pct: null,
      trailing_atr_mult: null,
    };
    const bandRes = buildTrendPreview({
      referencePrice: '100',
      sampleAtr: '2',
      config: bandOnlyCfg,
      tickSize: '0.01',
      stepSize: '0.01',
    });
    expect(bandRes.stopDistance).toBe('6');
    expect(bandRes.longStopPrice).toBe('94');
    expect(bandRes.maxLossUsdc).toBe('12');
    expect(bandRes.trailingSummary).toBe('Supertrend 收线动态轨道跟单');
    expect(hasDynamicStopUpdates(bandOnlyCfg)).toBe(true);

    const tighterCfg = {
      ...bandOnlyCfg,
      template: { ...bandOnlyCfg.template, stop_mode: 'tighter_of_both' as const },
      stop_atr_mult: '2.0',
    };
    const tighterRes = buildTrendPreview({
      referencePrice: '100',
      sampleAtr: '2',
      config: tighterCfg,
      tickSize: '0.01',
      stepSize: '0.01',
    });
    expect(tighterRes.stopDistance).toBe('4');
    expect(tighterRes.longStopPrice).toBe('96');

    const fixedOnlyCfg = {
      ...bandOnlyCfg,
      template: { ...bandOnlyCfg.template, stop_mode: 'fixed_atr_mult' as const },
      stop_atr_mult: '2.0',
    };
    expect(hasDynamicStopUpdates(fixedOnlyCfg)).toBe(false);
  });
});
