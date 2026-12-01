import { expect, it } from 'vitest';
import { describeNewGridConfig, diffGridConfig, sameGridConfig } from '../lib/configDiff';
import { pair } from './fixtures';

const base = () => { const { post_only: _postOnly, ...config } = pair('BTCUSDC').grid_config; return config; };

it('reports nothing when numeric strings only differ in formatting', () => {
  expect(diffGridConfig({ ...base(), grid_interval: '0.10', max_position_usdc: '1000' }, { ...base(), grid_interval: '0.1', max_position_usdc: '1000.0' })).toEqual([]);
});

it('treats an unset limit and an empty one as the same, but unset to a value as a change', () => {
  expect(diffGridConfig({ ...base(), min_price: null }, { ...base(), min_price: '' as unknown as null })).toEqual([]);
  expect(diffGridConfig({ ...base(), min_price: null }, { ...base(), min_price: '90' })).toEqual([
    expect.objectContaining({ key: 'min_price', label: '最低价格', before: '未设置', after: '90', risky: true }),
  ]);
});

it('flags direction and position-limit changes as risky and window changes as routine', () => {
  const changes = diffGridConfig({ ...base(), pause_on_max_position: true }, { ...base(), direction: 'SHORT', pause_on_max_position: false, buy_window: 9 });
  expect(changes.map(c => [c.key, c.risky])).toEqual([['direction', true], ['buy_window', false], ['pause_on_max_position', true]]);
  expect(changes[0]).toMatchObject({ before: '做多', after: '做空' });
});

it('deduplicates max-position policy diffs into a single row across all three policy modes', () => {
  const pausePolicy = { ...base(), max_position_usdc: '1000', pause_on_max_position: true, cancel_opening_on_max_position: false };
  const cancelOpeningPolicy = { ...base(), max_position_usdc: '1000', pause_on_max_position: false, cancel_opening_on_max_position: true };
  const limitOnlyPolicy = { ...base(), max_position_usdc: '1000', pause_on_max_position: false, cancel_opening_on_max_position: false };

  expect(diffGridConfig(pausePolicy, cancelOpeningPolicy)).toEqual([
    { key: 'pause_on_max_position', label: '持仓上限处理方式', before: '暂停策略', after: '仅撤开仓单', risky: true },
  ]);
  expect(diffGridConfig(limitOnlyPolicy, cancelOpeningPolicy)).toEqual([
    { key: 'pause_on_max_position', label: '持仓上限处理方式', before: '限制开仓', after: '仅撤开仓单', risky: true },
  ]);
  expect(sameGridConfig({ ...pausePolicy, post_only: true }, { ...pausePolicy, cancel_opening_on_max_position: true, post_only: true })).toBe(false);
  expect(sameGridConfig({ ...limitOnlyPolicy, post_only: true }, { ...cancelOpeningPolicy, post_only: true })).toBe(false);
  expect(describeNewGridConfig(cancelOpeningPolicy).filter(item => item.label.includes('上限'))).toEqual([
    { label: '持仓上限处理方式', risky: true, value: '仅撤开仓单' },
  ]);
});

import {
  describeNewMartingaleConfig,
  describeNewTrendConfig,
  diffGlobalConfig,
  diffMartingaleConfig,
  diffTrendConfig,
  sameMartingaleConfig,
  sameTrendConfig,
} from '../lib/configDiff';
import { defaultMartingaleConfig } from '../lib/martingalePreview';
import { defaultTrendConfig } from '../lib/trendPreview';
import { globalConfig } from './fixtures';

it('diffs Martingale config with immediate vs next_round scope and ignores formatting noise', () => {
  const mg = defaultMartingaleConfig('LONG');
  expect(sameMartingaleConfig(mg, { ...mg, base_order_usdc: '100.00', take_profit_pct: '1.50' })).toBe(true);
  const changes = diffMartingaleConfig(mg, {
    ...mg,
    base_order_usdc: '150',
    take_profit_pct: '2.0',
    trend_ema_filter: null,
  });
  expect(changes.map(c => [c.key, c.scope])).toEqual([
    ['base_order_usdc', 'next_round'],
    ['trend_ema_filter', 'next_round'],
    ['take_profit_pct', 'immediate'],
  ]);
  expect(describeNewMartingaleConfig(mg).length).toBeGreaterThan(10);
});

it('diffs Trend config across templates, sizing modes, ADX filter and stop rules', () => {
  const tr = defaultTrendConfig('BOTH');
  expect(sameTrendConfig(tr, { ...tr, stop_atr_mult: '2.50', sl_update_debounce_pct: '0.20' })).toBe(true);
  const changes = diffTrendConfig(tr, {
    ...tr,
    direction: 'SHORT',
    template: { template: 'supertrend', atr_period: 10, multiplier: '3.0', stop_mode: 'tighter_of_both' },
    sizing: { mode: 'fixed_risk_atr', risk_usdc: '30', atr_period: 14, stop_atr_mult: '2.5', max_position_usdc: '1500' },
    adx_filter: null,
  });
  expect(changes.map(c => c.key)).toEqual(['direction', 'template', 'adx_filter', 'sizing']);
  expect(describeNewTrendConfig(tr).some(item => item.label === '趋势信号模板')).toBe(true);
});

it('diffs GlobalConfig risk limits and credential changes', () => {
  const baseline = globalConfig({ global_max_position_notional: '1000', min_available_margin_pct: '15', has_api_key: true });
  expect(diffGlobalConfig(baseline, {
    global_max_position_notional: '1000.00',
    min_available_margin_pct: '15.0',
    pause_on_zero_available_margin: baseline.pause_on_zero_available_margin,
  })).toEqual([]);
  const changes = diffGlobalConfig(baseline, {
    global_max_position_notional: '2000',
    min_available_margin_pct: '15',
    pause_on_zero_available_margin: !baseline.pause_on_zero_available_margin,
    clear_api_credentials: true,
    clear_telegram_credentials: true,
    clear_ntfy_credentials: true,
  });
  expect(changes).toHaveLength(5);
  expect(changes.some(c => c.includes('2000'))).toBe(true);
  expect(changes.some(c => c.includes('Telegram'))).toBe(true);
  expect(changes.some(c => c.includes('ntfy'))).toBe(true);
});
