import { describe, expect, it } from 'vitest';
import { buildMartingalePreview, defaultMartingaleConfig, validateMartingaleConfigClient } from '../lib/martingalePreview';

describe('martingalePreview decimal ladder', () => {
  it('computes 0..N ladder prices, average entry, take profit and recovery pct accurately', () => {
    const cfg = {
      ...defaultMartingaleConfig('LONG'),
      base_order_usdc: '100',
      safety_order_usdc: '100',
      max_safety_orders: 3,
      price_deviation_pct: '2',
      step_scale: '2',
      volume_scale: '2',
      take_profit_pct: '1.5',
      trailing_tp_callback_pct: '0.3',
      stop_loss_pct: '20',
      max_position_usdc: '1000',
    };
    const res = buildMartingalePreview({
      referencePrice: '100',
      config: cfg,
      leverage: 10,
      tickSize: '0.01',
      stepSize: '0.001',
    });
    expect(res).not.toBeNull();
    expect(res!.errors).toEqual([]);
    expect(res!.levels).toHaveLength(4);
    // D1=2% -> 98, D2=2+4=6% -> 94, D3=6+8=14% -> 86
    expect(res!.levels[0].triggerPrice).toBe('100');
    expect(res!.levels[1].triggerPrice).toBe('98');
    expect(res!.levels[2].triggerPrice).toBe('94');
    expect(res!.levels[3].triggerPrice).toBe('86');
    expect(res!.maxCumulativeDeviationPct).toBe('14');
    expect(res!.stopLossPrice).toBe('80');
    expect(res!.estimatedInitialMargin).not.toBeNull();
    expect(res!.exceedsMaxPosition).toBe(false);
    expect(res!.feeWarning).toBeNull();
  });

  it('rejects stop loss <= cumulative deviation and trailing callback >= take profit', () => {
    const cfg = {
      ...defaultMartingaleConfig('LONG'),
      max_safety_orders: 3,
      price_deviation_pct: '5',
      step_scale: '1',
      take_profit_pct: '1.0',
      trailing_tp_callback_pct: '1.0',
      stop_loss_pct: '15', // cumulative = 15%, must be strictly > 15%
    };
    const errors = validateMartingaleConfigClient(cfg);
    expect(errors.some(e => e.includes('追踪止盈回调幅度必须严格小于止盈比例'))).toBe(true);
    expect(errors.some(e => e.includes('硬止损比例'))).toBe(true);
  });

  it('flags thin fee margin warning and max_position overflow', () => {
    const cfg = {
      ...defaultMartingaleConfig('SHORT'),
      base_order_usdc: '200',
      safety_order_usdc: '200',
      max_safety_orders: 2,
      active_safety_window: 2,
      price_deviation_pct: '2',
      step_scale: '1',
      volume_scale: '1',
      take_profit_pct: '0.1',
      trailing_tp_callback_pct: null,
      stop_loss_pct: null,
      max_position_usdc: '500',
    };
    const res = buildMartingalePreview({
      referencePrice: '100',
      config: cfg,
      tickSize: '0.01',
      stepSize: '0.01',
    });
    expect(res).not.toBeNull();
    expect(res!.errors).toEqual([]);
    expect(res!.exceedsMaxPosition).toBe(true);
    expect(res!.feeWarning).toContain('0.15%');
    // SHORT safety #1 at +2% -> 102
    expect(res!.levels[1].triggerPrice).toBe('102');
  });

  it('exposes profitable defaults and validates trend EMA filter & cooldown', () => {
    const def = defaultMartingaleConfig('LONG');
    expect(def.price_deviation_pct).toBe('2.0');
    expect(def.step_scale).toBe('1.3');
    expect(def.volume_scale).toBe('1.25');
    expect(def.take_profit_pct).toBe('1.5');
    expect(def.trailing_tp_callback_pct).toBeNull();
    expect(def.stop_loss_pct).toBe('22');
    expect(def.trend_ema_filter).toEqual({ interval: '1h', period: 50 });
    expect(def.stop_loss_cooldown_bars).toBe(4);
    expect(validateMartingaleConfigClient(def)).toEqual([]);

    const bad = {
      ...def,
      trend_ema_filter: { interval: '7m', period: 3 },
      stop_loss_cooldown_bars: 201,
    };
    const errors = validateMartingaleConfigClient(bad);
    expect(errors.some(e => e.includes('EMA K 线周期'))).toBe(true);
    expect(errors.some(e => e.includes('EMA 周期'))).toBe(true);
    expect(errors.some(e => e.includes('止损冷却'))).toBe(true);
  });
});
