import { useContext, useDeferredValue, useEffect, useState, type RefObject } from 'react';
import { Alert, Button, Card, Col, Form, Input, InputNumber, Row, Select, Switch, Tag, type FormInstance } from 'antd';
import { describeNewGridConfig, describeNewMartingaleConfig, describeNewTrendConfig, diffGridConfig, diffMartingaleConfig, diffTrendConfig, type FieldChange, type MartingaleFieldChange, type TrendFieldChange } from '../lib/configDiff';
import { positiveDecimalText, supertrendStopModeLabel } from '../lib/format';
import { exceeds, gridIntervalError, isPercentDecimal, isPositiveDecimal, MAX_CONFIG_NOTIONAL_OR_PRICE, orderAmountError, priceRangeError } from '../lib/gridPreview';
import { defaultMartingaleConfig, validateMartingaleConfigFieldErrors } from '../lib/martingalePreview';
import { defaultTrendConfig, validateTrendConfigFieldErrors } from '../lib/trendPreview';
import { entryMarkExpiry, isEntryMarkFresh } from '../lib/portfolio';
import { useExpired } from '../lib/useNow';
import { AccountsContext } from '../lib/session';
import type { BacktestRoutePrefill } from '../lib/backtest';
import type { GridConfig, MartingaleBaseOrderType, MartingaleConfig, Mode, StrategyType, TrendConfig, TrendDirectionMode, TrendSizingMode, TrendTemplateConfig } from '../lib/types';

export interface FormValues extends Omit<GridConfig, 'post_only' | 'direction'> {
  strategy_type: StrategyType;
  strategy_name?: string | null;
  direction: TrendDirectionMode;
  base_order_usdc: string;
  safety_order_usdc: string;
  max_safety_orders: number;
  price_deviation_pct: string;
  step_scale: string;
  volume_scale: string;
  active_safety_window: number;
  take_profit_pct: string;
  trailing_tp_callback_pct: string | null;
  stop_loss_pct: string | null;
  stop_after_stop_loss: boolean;
  auto_restart: boolean;
  base_order_type: MartingaleBaseOrderType;
  post_only_safety: boolean;
  entry_rsi_enabled: boolean;
  entry_rsi_interval: string;
  entry_rsi_period: number;
  entry_rsi_threshold: string;
  trend_ema_enabled: boolean;
  trend_ema_interval: string;
  trend_ema_period: number;
  stop_loss_cooldown_bars: number;
  kline_interval: string;
  template: TrendTemplateConfig;
  sizing: TrendSizingMode;
  atr_period: number;
  stop_atr_mult: string | null;
  trailing_activation_pct: string | null;
  trailing_callback_pct: string | null;
  trailing_atr_mult: string | null;
  sl_update_debounce_pct: string;
  adx_filter_enabled: boolean;
  adx_period: number;
  adx_min_adx: string;
}

const DEFAULT_MG = defaultMartingaleConfig();
const DEFAULT_TREND = defaultTrendConfig();
export const defaults: FormValues = {
  strategy_type: 'grid',
  strategy_name: '',
  symbol: '',
  direction: 'LONG',
  grid_interval: '0.1',
  order_amount_usdc: '100',
  buy_window: 3,
  sell_window: 3,
  min_price: null,
  max_price: null,
  max_position_usdc: '1000',
  pause_on_max_position: true,
  cancel_opening_on_max_position: false,
  min_liquidation_distance_pct: null,
  base_order_usdc: DEFAULT_MG.base_order_usdc,
  safety_order_usdc: DEFAULT_MG.safety_order_usdc,
  max_safety_orders: DEFAULT_MG.max_safety_orders,
  price_deviation_pct: DEFAULT_MG.price_deviation_pct,
  step_scale: DEFAULT_MG.step_scale,
  volume_scale: DEFAULT_MG.volume_scale,
  active_safety_window: DEFAULT_MG.active_safety_window,
  take_profit_pct: DEFAULT_MG.take_profit_pct,
  trailing_tp_callback_pct: DEFAULT_MG.trailing_tp_callback_pct,
  stop_loss_pct: DEFAULT_MG.stop_loss_pct,
  stop_after_stop_loss: DEFAULT_MG.stop_after_stop_loss,
  auto_restart: DEFAULT_MG.auto_restart,
  base_order_type: DEFAULT_MG.base_order_type,
  post_only_safety: DEFAULT_MG.post_only_safety,
  entry_rsi_enabled: false,
  entry_rsi_interval: '15m',
  entry_rsi_period: 14,
  entry_rsi_threshold: '35',
  trend_ema_enabled: Boolean(DEFAULT_MG.trend_ema_filter),
  trend_ema_interval: DEFAULT_MG.trend_ema_filter?.interval ?? '1h',
  trend_ema_period: DEFAULT_MG.trend_ema_filter?.period ?? 50,
  stop_loss_cooldown_bars: DEFAULT_MG.stop_loss_cooldown_bars ?? 4,
  kline_interval: DEFAULT_TREND.kline_interval,
  template: DEFAULT_TREND.template,
  sizing: DEFAULT_TREND.sizing,
  atr_period: DEFAULT_TREND.atr_period,
  stop_atr_mult: DEFAULT_TREND.stop_atr_mult,
  trailing_activation_pct: DEFAULT_TREND.trailing_activation_pct,
  trailing_callback_pct: DEFAULT_TREND.trailing_callback_pct,
  trailing_atr_mult: DEFAULT_TREND.trailing_atr_mult,
  sl_update_debounce_pct: DEFAULT_TREND.sl_update_debounce_pct,
  adx_filter_enabled: Boolean(DEFAULT_TREND.adx_filter),
  adx_period: DEFAULT_TREND.adx_filter?.period ?? 14,
  adx_min_adx: DEFAULT_TREND.adx_filter?.min_adx ?? '20',
};

export function toMartingaleConfig(values: Partial<FormValues>): MartingaleConfig {
  const direction: 'LONG' | 'SHORT' = values.direction === 'SHORT' ? 'SHORT' : 'LONG';
  const entryRsiEnabled = Boolean(values.entry_rsi_enabled);
  const trendEmaEnabled = Boolean(values.trend_ema_enabled);
  const trailing = values.trailing_tp_callback_pct != null && String(values.trailing_tp_callback_pct).trim() !== ''
    ? String(values.trailing_tp_callback_pct).trim()
    : null;
  const stopLoss = values.stop_loss_pct != null && String(values.stop_loss_pct).trim() !== ''
    ? String(values.stop_loss_pct).trim()
    : null;
  const maxPos = values.max_position_usdc != null && String(values.max_position_usdc).trim() !== ''
    ? String(values.max_position_usdc).trim()
    : null;
  const minLiq = values.min_liquidation_distance_pct != null && String(values.min_liquidation_distance_pct).trim() !== ''
    ? String(values.min_liquidation_distance_pct).trim()
    : null;
  return {
    direction,
    base_order_usdc: String(values.base_order_usdc ?? DEFAULT_MG.base_order_usdc).trim(),
    safety_order_usdc: String(values.safety_order_usdc ?? DEFAULT_MG.safety_order_usdc).trim(),
    max_safety_orders: Number(values.max_safety_orders ?? DEFAULT_MG.max_safety_orders),
    price_deviation_pct: String(values.price_deviation_pct ?? DEFAULT_MG.price_deviation_pct).trim(),
    step_scale: String(values.step_scale ?? DEFAULT_MG.step_scale).trim(),
    volume_scale: String(values.volume_scale ?? DEFAULT_MG.volume_scale).trim(),
    active_safety_window: Number(values.active_safety_window ?? DEFAULT_MG.active_safety_window),
    take_profit_pct: String(values.take_profit_pct ?? DEFAULT_MG.take_profit_pct).trim(),
    trailing_tp_callback_pct: trailing,
    stop_loss_pct: stopLoss,
    stop_after_stop_loss: Boolean(values.stop_after_stop_loss ?? DEFAULT_MG.stop_after_stop_loss),
    auto_restart: Boolean(values.auto_restart ?? DEFAULT_MG.auto_restart),
    entry_rsi: entryRsiEnabled ? {
      interval: String(values.entry_rsi_interval ?? '15m'),
      period: Number(values.entry_rsi_period ?? 14),
      threshold: String(values.entry_rsi_threshold ?? (direction === 'SHORT' ? '65' : '35')).trim(),
    } : null,
    trend_ema_filter: trendEmaEnabled ? {
      interval: String(values.trend_ema_interval ?? '1h'),
      period: Number(values.trend_ema_period ?? 50),
    } : null,
    stop_loss_cooldown_bars: Number(values.stop_loss_cooldown_bars ?? 0),
    base_order_type: (values.base_order_type ?? DEFAULT_MG.base_order_type) as MartingaleBaseOrderType,
    post_only_safety: Boolean(values.post_only_safety ?? DEFAULT_MG.post_only_safety),
    max_position_usdc: maxPos,
    min_liquidation_distance_pct: minLiq,
  };
}
const optStr = (value: unknown): string | null => value != null && String(value).trim() !== '' ? String(value).trim() : null;

export function toTrendConfig(values: Partial<FormValues>): TrendConfig {
  const direction: TrendDirectionMode = values.direction === 'SHORT' || values.direction === 'BOTH' ? values.direction : 'LONG';
  const rawTpl = values.template ?? DEFAULT_TREND.template;
  let template: TrendTemplateConfig;
  if (rawTpl.template === 'dual_ema') {
    template = {
      template: 'dual_ema',
      fast_period: Number(rawTpl.fast_period ?? 12),
      slow_period: Number(rawTpl.slow_period ?? 26),
      min_spread_pct: String(rawTpl.min_spread_pct ?? '0.1').trim(),
      cooldown_bars: Number(rawTpl.cooldown_bars ?? 1),
    };
  } else if (rawTpl.template === 'supertrend') {
    template = {
      template: 'supertrend',
      atr_period: Number(rawTpl.atr_period ?? 10),
      multiplier: String(rawTpl.multiplier ?? '3.0').trim(),
      stop_mode: rawTpl.stop_mode ?? 'tighter_of_both',
    };
  } else {
    const rawFilter = rawTpl.filter_ema_period;
    template = {
      template: 'donchian',
      entry_period: Number(rawTpl.entry_period ?? 20),
      exit_period: Number(rawTpl.exit_period ?? 10),
      filter_ema_period: rawFilter != null && String(rawFilter).trim() !== '' ? Number(rawFilter) : null,
    };
  }
  const rawSizing = values.sizing ?? DEFAULT_TREND.sizing;
  const sizing: TrendSizingMode = rawSizing.mode === 'fixed_risk_atr'
    ? {
      mode: 'fixed_risk_atr',
      risk_usdc: String(rawSizing.risk_usdc ?? '25').trim(),
      atr_period: Number(rawSizing.atr_period ?? 14),
      stop_atr_mult: String(rawSizing.stop_atr_mult ?? '2.5').trim(),
      max_position_usdc: String(rawSizing.max_position_usdc ?? '2000').trim(),
    }
    : {
      mode: 'fixed_notional',
      order_usdc: String(rawSizing.order_usdc ?? '200').trim(),
    };

  return {
    direction,
    kline_interval: String(values.kline_interval ?? DEFAULT_TREND.kline_interval).trim(),
    template,
    sizing,
    atr_period: Number(values.atr_period ?? DEFAULT_TREND.atr_period),
    stop_atr_mult: optStr(values.stop_atr_mult),
    trailing_activation_pct: optStr(values.trailing_activation_pct),
    trailing_callback_pct: optStr(values.trailing_callback_pct),
    trailing_atr_mult: optStr(values.trailing_atr_mult),
    sl_update_debounce_pct: String(values.sl_update_debounce_pct ?? DEFAULT_TREND.sl_update_debounce_pct).trim(),
    max_position_usdc: optStr(values.max_position_usdc),
    min_liquidation_distance_pct: optStr(values.min_liquidation_distance_pct),
    adx_filter: values.adx_filter_enabled ? {
      period: Number(values.adx_period ?? 14),
      min_adx: String(values.adx_min_adx ?? '20').trim(),
    } : null,
  };
}

export function mergeLoadedConfigToFormValues(
  data: GridConfig & { strategy_type?: StrategyType; strategy_name?: string | null; martingale_config?: MartingaleConfig | null; trend_config?: TrendConfig | null },
): FormValues {
  const mg = data.martingale_config;
  const trend = data.trend_config;
  const strategyType: StrategyType = data.strategy_type === 'trend' || trend
    ? 'trend'
    : data.strategy_type === 'martingale' || mg
      ? 'martingale'
      : 'grid';
  const effectiveMg = mg ?? DEFAULT_MG;
  const effectiveTrend = trend ?? DEFAULT_TREND;
  return {
    ...defaults,
    ...data,
    strategy_type: strategyType,
    strategy_name: data.strategy_name ?? '',
    direction: strategyType === 'trend' ? effectiveTrend.direction : strategyType === 'martingale' ? effectiveMg.direction : data.direction,
    max_position_usdc: strategyType === 'trend'
      ? effectiveTrend.max_position_usdc
      : strategyType === 'martingale'
        ? effectiveMg.max_position_usdc
        : data.max_position_usdc,
    min_liquidation_distance_pct: strategyType === 'trend'
      ? (effectiveTrend.min_liquidation_distance_pct ?? data.min_liquidation_distance_pct ?? null)
      : strategyType === 'martingale'
        ? (effectiveMg.min_liquidation_distance_pct ?? data.min_liquidation_distance_pct ?? null)
        : data.min_liquidation_distance_pct,
    base_order_usdc: effectiveMg.base_order_usdc,
    safety_order_usdc: effectiveMg.safety_order_usdc,
    max_safety_orders: effectiveMg.max_safety_orders,
    price_deviation_pct: effectiveMg.price_deviation_pct,
    step_scale: effectiveMg.step_scale,
    volume_scale: effectiveMg.volume_scale,
    active_safety_window: effectiveMg.active_safety_window,
    take_profit_pct: effectiveMg.take_profit_pct,
    trailing_tp_callback_pct: effectiveMg.trailing_tp_callback_pct,
    stop_loss_pct: effectiveMg.stop_loss_pct,
    stop_after_stop_loss: effectiveMg.stop_after_stop_loss,
    auto_restart: effectiveMg.auto_restart,
    base_order_type: effectiveMg.base_order_type,
    post_only_safety: effectiveMg.post_only_safety,
    entry_rsi_enabled: Boolean(effectiveMg.entry_rsi),
    entry_rsi_interval: effectiveMg.entry_rsi?.interval ?? '15m',
    entry_rsi_period: effectiveMg.entry_rsi?.period ?? 14,
    entry_rsi_threshold: effectiveMg.entry_rsi?.threshold ?? (effectiveMg.direction === 'SHORT' ? '65' : '35'),
    trend_ema_enabled: Boolean(effectiveMg.trend_ema_filter),
    trend_ema_interval: effectiveMg.trend_ema_filter?.interval ?? '1h',
    trend_ema_period: effectiveMg.trend_ema_filter?.period ?? 50,
    stop_loss_cooldown_bars: effectiveMg.stop_loss_cooldown_bars ?? 0,
    kline_interval: effectiveTrend.kline_interval,
    template: effectiveTrend.template,
    sizing: effectiveTrend.sizing,
    atr_period: effectiveTrend.atr_period,
    stop_atr_mult: effectiveTrend.stop_atr_mult,
    trailing_activation_pct: effectiveTrend.trailing_activation_pct,
    trailing_callback_pct: effectiveTrend.trailing_callback_pct,
    trailing_atr_mult: effectiveTrend.trailing_atr_mult,
    sl_update_debounce_pct: effectiveTrend.sl_update_debounce_pct,
    adx_filter_enabled: Boolean(effectiveTrend.adx_filter),
    adx_period: effectiveTrend.adx_filter?.period ?? 14,
    adx_min_adx: effectiveTrend.adx_filter?.min_adx ?? '20',
  };
}

export function mergeBacktestPrefillToFormValues(prefill: BacktestRoutePrefill): FormValues {
  const strategyType: StrategyType = prefill.strategy_type
    ?? (prefill.martingale_config ? 'martingale' : prefill.trend_config ? 'trend' : 'grid');
  return mergeLoadedConfigToFormValues({
    symbol: prefill.symbol?.trim().toUpperCase() ?? '',
    direction: prefill.direction ?? 'LONG',
    grid_interval: prefill.grid_interval ?? defaults.grid_interval,
    order_amount_usdc: prefill.order_amount_usdc ?? defaults.order_amount_usdc,
    buy_window: prefill.buy_window ?? defaults.buy_window,
    sell_window: prefill.sell_window ?? defaults.sell_window,
    post_only: true,
    min_price: prefill.min_price ?? null,
    max_price: prefill.max_price ?? null,
    max_position_usdc: prefill.max_position_usdc ?? null,
    pause_on_max_position: prefill.pause_on_max_position ?? defaults.pause_on_max_position,
    cancel_opening_on_max_position: prefill.cancel_opening_on_max_position ?? defaults.cancel_opening_on_max_position,
    min_liquidation_distance_pct: prefill.min_liquidation_distance_pct ?? null,
    strategy_type: strategyType,
    strategy_name: '',
    martingale_config: prefill.martingale_config ?? null,
    trend_config: prefill.trend_config ?? null,
  });
}

const baseDirectionOptions: { value: TrendDirectionMode; label: string }[] = [
  { value: 'LONG', label: '做多 · 买入开仓 / 卖出平仓' },
  { value: 'SHORT', label: '做空 · 卖出开仓 / 买入平仓' },
];
const trendDirectionOptions: { value: TrendDirectionMode; label: string }[] = [
  { value: 'LONG', label: '做多 · 只跟随多头趋势' },
  { value: 'SHORT', label: '做空 · 只跟随空头趋势' },
  { value: 'BOTH', label: '双向反手 · 先平旧仓再反向开仓' },
];
const strategyTypeOptions = [
  { value: 'grid', label: '网格策略（等差区间挂单）' },
  { value: 'martingale', label: '马丁格尔（定投阶梯摊薄 + 追踪止盈）' },
  { value: 'trend', label: 'CTA 趋势（唐奇安突破 / 双均线 / Supertrend）' },
];
const rsiIntervalOptions = [
  { value: '1m', label: '1m' },
  { value: '3m', label: '3m' },
  { value: '5m', label: '5m' },
  { value: '15m', label: '15m' },
  { value: '30m', label: '30m' },
  { value: '1h', label: '1h' },
  { value: '4h', label: '4h' },
  { value: '1d', label: '1d' },
];
const trendIntervalOptions = [
  { value: '1m', label: '1m' },
  { value: '3m', label: '3m' },
  { value: '5m', label: '5m' },
  { value: '15m', label: '15m' },
  { value: '30m', label: '30m' },
  { value: '1h', label: '1h' },
  { value: '2h', label: '2h' },
  { value: '4h', label: '4h' },
  { value: '6h', label: '6h' },
  { value: '12h', label: '12h' },
  { value: '1d', label: '1d' },
];

export type OccupiedLegs = { LONG?: string; SHORT?: string; BOTH?: string };

export function useLiveSymbolMark(symbol: string | undefined, mode: Mode | undefined, enabled: boolean): string | undefined {
  const accounts = useContext(AccountsContext);
  const entry = enabled && symbol
    ? accounts.find(item => item.snapshot.symbol === symbol && item.mode === mode && !item.account_observation_stale)
    : undefined;
  useExpired(entry ? entryMarkExpiry(entry, Date.now()) : Infinity);
  return entry && isEntryMarkFresh(entry, Date.now())
    ? positiveDecimalText(entry.snapshot.ticker.mark_price) ?? undefined
    : undefined;
}

export function LiveConfigConfirmContent({
  changes,
  martingaleChanges,
  trendChanges,
  values,
}: {
  changes: FieldChange[] | null;
  martingaleChanges?: MartingaleFieldChange[] | null;
  trendChanges?: TrendFieldChange[] | null;
  values: FormValues;
}) {
  const isMartingale = values.strategy_type === 'martingale';
  const isTrend = values.strategy_type === 'trend';
  const gridCompatible: Omit<GridConfig, 'post_only'> = {
    ...values,
    direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
  };
  const items = isMartingale
    ? (martingaleChanges
      ? martingaleChanges.map(item => ({
        key: String(item.key),
        label: `${item.label}（${item.scope === 'immediate' ? '立即生效' : '下一轮生效'}）`,
        before: item.before,
        after: item.after,
        risky: item.risky,
      }))
      : describeNewMartingaleConfig(toMartingaleConfig(values)).map(item => ({ key: item.label, label: item.label, before: '', after: item.value, risky: item.risky })))
    : isTrend
      ? (trendChanges
        ? trendChanges.map(item => ({ key: item.key, label: item.label, before: item.before, after: item.after, risky: item.risky }))
        : describeNewTrendConfig(toTrendConfig(values)).map(item => ({ key: item.label, label: item.label, before: '', after: item.value, risky: item.risky })))
      : (changes ?? describeNewGridConfig(gridCompatible).map(item => ({ key: item.label, label: item.label, before: '', after: item.value, risky: item.risky })));
  const isEditing = isMartingale
    ? martingaleChanges !== null && martingaleChanges !== undefined
    : isTrend
      ? trendChanges !== null && trendChanges !== undefined
      : changes !== null;
  return <div className="confirm-changes">
    <p>实盘使用真实资金，请核对以下{isEditing ? '修改' : '参数'}。</p>
    {isEditing && items.length === 0 && <p className="muted">未检测到参数修改，将按当前参数重新保存。</p>}
    <dl>
      {items.map(item => <div key={item.key} className={item.risky ? 'confirm-risky' : undefined}>
        <dt>{item.label}</dt>
        <dd>{item.before ? <><s>{item.before}</s> → <strong>{item.after}</strong></> : <strong>{item.after}</strong>}</dd>
      </div>)}
    </dl>
  </div>;
}

export function PairBasicSection({
  live,
  adding,
  strategyType,
  holdingTrendPosition,
  formDisabled,
  selectedSymbol,
  occupiedLegs,
  latestPrice,
  quote,
  symbolOptions,
  symbolsFetching,
  symbolsError,
  previewFetching,
  previewError,
  onRetrySymbols,
  onRetryPreview,
}: {
  live: boolean;
  adding: boolean;
  strategyType: StrategyType;
  holdingTrendPosition?: boolean;
  formDisabled: boolean;
  selectedSymbol: string | undefined;
  occupiedLegs?: OccupiedLegs;
  latestPrice: string | null;
  quote: string;
  symbolOptions: { value: string; label: string }[];
  symbolsFetching: boolean;
  symbolsError: boolean;
  previewFetching: boolean;
  previewError?: Error | null;
  onRetrySymbols: () => void;
  onRetryPreview?: () => void;
}) {
  const rawDirections = strategyType === 'trend' ? trendDirectionOptions : baseDirectionOptions;
  const directionOptions = rawDirections.map(opt => {
    const conflict = opt.value === 'LONG'
      ? (occupiedLegs?.LONG || occupiedLegs?.BOTH)
      : opt.value === 'SHORT'
        ? (occupiedLegs?.SHORT || occupiedLegs?.BOTH)
        : (occupiedLegs?.BOTH || occupiedLegs?.LONG || occupiedLegs?.SHORT);
    if (!conflict) return opt;
    const verb = opt.value === 'LONG' ? '做多' : opt.value === 'SHORT' ? '做空' : '双向反手';
    return {
      value: opt.value,
      disabled: true,
      label: `${verb} · 已被「${conflict}」占用`,
    };
  });
  return <Card title="基本设置">
    {live && <Alert type="warning" showIcon className="config-live-alert" title="实盘使用真实资金，请核对交易方向和风险限制。" />}
    <Row gutter={[20, 16]}>
      <Col xs={24} md={12}>
        <Form.Item
          name="strategy_type"
          label="策略类型"
          extra={!adding ? '已创建策略不支持切换策略类型' : '创建后可在同一交易对的多空双腿分别运行不同策略'}
        >
          <Select options={strategyTypeOptions} disabled={!adding || formDisabled} />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="strategy_name" label="策略别名（可选）" extra="用于区分同交易对不同方向策略，如「BTC 回调马丁」">
          <Input placeholder="留空则默认按交易对显示" maxLength={48} />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item
          name="symbol"
          label="合约交易对"
          rules={[{ required: true, message: '请选择交易对' }]}
          getValueProps={value => ({ value: value || undefined })}
          extra={
            adding && symbolsError ? <span>交易对加载失败 <Button type="link" onClick={onRetrySymbols}>重试</Button></span>
            : adding && selectedSymbol ? (
              previewFetching ? '正在获取最新价格...'
              : previewError ? <span className="negative">行情与交易规则加载失败{previewError.message ? `：${previewError.message}` : ''} {onRetryPreview && <Button type="link" onClick={onRetryPreview}>重试</Button>}</span>
              : latestPrice ? `最新价格：${latestPrice}${quote ? ` ${quote}` : ''}` : undefined
            )
            : undefined
          }
        >
          {adding ? (
            <Select
              className="symbol-field"
              showSearch
              optionFilterProp="label"
              placeholder={symbolsFetching ? '正在加载交易对...' : '搜索并选择交易对'}
              loading={symbolsFetching}
              disabled={formDisabled || symbolsFetching || symbolsError}
              notFoundContent="没有匹配的交易对"
              options={symbolOptions}
            />
          ) : (
            <Input className="symbol-field" disabled />
          )}
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item
          name="direction"
          label="交易方向"
          rules={[{ required: true }]}
          extra={
            strategyType === 'martingale' && !adding
              ? '马丁格尔策略不允许直接切换做多/做空方向，请新建对应方向策略'
              : strategyType === 'trend' && !adding && holdingTrendPosition
                ? '当前持有 CTA 持仓，交易方向已锁定；平仓后可修改'
                : (occupiedLegs?.BOTH || (occupiedLegs?.LONG && occupiedLegs?.SHORT))
                  ? '该交易对仓位腿已被现有策略占用，请选用其他交易对或先清理'
                  : undefined
          }
        >
          <Select options={directionOptions} disabled={formDisabled || (strategyType === 'martingale' && !adding) || (strategyType === 'trend' && !adding && Boolean(holdingTrendPosition))} />
        </Form.Item>
      </Col>
    </Row>
  </Card>;
}

export function PairGridParamsSection({
  effectiveMarkRef,
  tickSize,
  stepSize,
  minQty,
  minNotional,
}: {
  effectiveMarkRef: RefObject<string | undefined>;
  tickSize: string | undefined;
  stepSize: string | undefined;
  minQty: string | undefined;
  minNotional: string | undefined;
}) {
  return <Card title="网格参数">
    <Row gutter={[20, 16]}>
      <Col xs={24} md={12}><Form.Item name="grid_interval" label="网格间距" dependencies={['symbol']} extra="相邻网格价格的固定差值，单位为报价资产" rules={[{ required: true, message: '请输入网格间距' }, () => ({ validator: (_, value) => { if (value == null || value === '') return Promise.resolve(); if (!isPositiveDecimal(value)) return Promise.reject(new Error('网格间距必须大于 0')); const error = gridIntervalError(value, tickSize); return error ? Promise.reject(new Error(error)) : Promise.resolve(); } })]}><InputNumber stringMode min="0" className="full-width-input" /></Form.Item></Col>
      <Col xs={24} md={12}><Form.Item name="order_amount_usdc" label="每格金额（报价资产）" dependencies={['symbol']} rules={[{ required: true, message: '请输入每格金额' }, () => ({ validator: (_, value) => { if (value == null || value === '') return Promise.resolve(); if (!isPositiveDecimal(value)) return Promise.reject(new Error('每格金额必须大于 0')); const error = orderAmountError(value, effectiveMarkRef.current, { stepSize, minQty, minNotional }); return error ? Promise.reject(new Error(error)) : Promise.resolve(); } })]}><InputNumber stringMode min="0" className="full-width-input" /></Form.Item></Col>
      <Col xs={24} md={12}><Form.Item name="buy_window" label="买单窗口" extra="当前价格下方预挂的买单数量，范围为 1–50" rules={[{ required: true }]}><InputNumber min={1} max={50} precision={0} className="full-width-input" /></Form.Item></Col>
      <Col xs={24} md={12}><Form.Item name="sell_window" label="卖单窗口" extra="当前价格上方预挂的卖单数量，范围为 1–50" rules={[{ required: true }]}><InputNumber min={1} max={50} precision={0} className="full-width-input" /></Form.Item></Col>
    </Row>
  </Card>;
}

export function PairMartingaleParamsSection({
  adding,
  form,
  effectiveMarkRef,
  stepSize,
  minQty,
  minNotional,
}: {
  adding: boolean;
  form: FormInstance<FormValues>;
  effectiveMarkRef: RefObject<string | undefined>;
  stepSize: string | undefined;
  minQty: string | undefined;
  minNotional: string | undefined;
}) {
  const rsiEnabled = Boolean(Form.useWatch('entry_rsi_enabled', form));
  const trendEmaEnabled = Boolean(Form.useWatch('trend_ema_enabled', form));
  const direction = Form.useWatch('direction', form) ?? 'LONG';
  const scopeTag = (scope: 'immediate' | 'next_round') => adding ? null : (
    <Tag color={scope === 'immediate' ? 'green' : 'gold'} style={{ marginLeft: 6 }}>
      {scope === 'immediate' ? '立即生效' : '下一轮生效'}
    </Tag>
  );
  const fieldValidator = (fieldKey: string) => () => ({
    validator: () => {
      const err = validateMartingaleConfigFieldErrors(toMartingaleConfig(form.getFieldsValue(true)))[fieldKey];
      return err ? Promise.reject(new Error(err)) : Promise.resolve();
    },
  });

  return <Card title="马丁格尔阶梯参数">
    <Row gutter={[20, 16]}>
      <Col xs={24} md={12}>
        <Form.Item
          name="base_order_usdc"
          label={<>首单金额（报价资产）{scopeTag('next_round')}</>}
          dependencies={['symbol']}
          rules={[
            { required: true, message: '请输入首单金额' },
            () => ({
              validator: (_, value) => {
                if (value == null || value === '') return Promise.resolve();
                if (!isPositiveDecimal(value)) return Promise.reject(new Error('首单金额必须大于 0'));
                const error = orderAmountError(value, effectiveMarkRef.current, { stepSize, minQty, minNotional });
                return error ? Promise.reject(new Error(error)) : Promise.resolve();
              },
            }),
          ]}
        >
          <InputNumber stringMode min="0" className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item
          name="safety_order_usdc"
          label={<>安全单基础金额（报价资产）{scopeTag('next_round')}</>}
          rules={[
            { required: true, message: '请输入安全单基础金额' },
            () => ({
              validator: (_, value) => value != null && value !== '' && !isPositiveDecimal(value)
                ? Promise.reject(new Error('安全单金额必须大于 0'))
                : Promise.resolve(),
            }),
          ]}
        >
          <InputNumber stringMode min="0" className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="max_safety_orders" label={<>最大安全单数{scopeTag('next_round')}</>} extra="范围 1–15" rules={[{ required: true }, fieldValidator('max_safety_orders')]}>
          <InputNumber min={1} max={15} precision={0} className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item
          name="active_safety_window"
          label={<>前置安全单窗口{scopeTag('next_round')}</>}
          dependencies={['max_safety_orders']}
          extra="同时在交易所预挂的安全单档位数（1 至最大安全单数），其余档位逐档递补"
          rules={[
            { required: true },
            ({ getFieldValue }) => ({
              validator: (_, value) => {
                const maxOrders = Number(getFieldValue('max_safety_orders') ?? 15);
                return Number.isInteger(Number(value)) && Number(value) >= 1 && Number(value) <= maxOrders
                  ? Promise.resolve()
                  : Promise.reject(new Error(`窗口须在 1–${maxOrders} 之间`));
              },
            }),
          ]}
        >
          <InputNumber min={1} max={15} precision={0} className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="price_deviation_pct" label={<>初始间距（%）{scopeTag('next_round')}</>} dependencies={['step_scale', 'max_safety_orders', 'direction']} extra="第 1 档安全单相对首单价格的偏离百分比" rules={[{ required: true, message: '请输入初始间距' }, fieldValidator('price_deviation_pct')]}>
          <InputNumber stringMode min="0" className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="step_scale" label={<>间距倍数{scopeTag('next_round')}</>} dependencies={['price_deviation_pct', 'max_safety_orders', 'direction']} extra="范围 [1.0, 5.0]" rules={[{ required: true, message: '请输入间距倍数' }, fieldValidator('step_scale')]}>
          <InputNumber stringMode min="1" max="5" className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="volume_scale" label={<>金额倍数{scopeTag('next_round')}</>} extra="范围 [1.0, 5.0]，每档安全单按此倍数放大" rules={[{ required: true, message: '请输入金额倍数' }, fieldValidator('volume_scale')]}>
          <InputNumber stringMode min="1" max="5" className="full-width-input" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="base_order_type" label={<>首单下单方式{scopeTag('next_round')}</>} rules={[{ required: true }]}>
          <Select options={[{ value: 'MARKET', label: '市价立即成交（MARKET）' }, { value: 'LIMIT', label: '限价挂单（LIMIT）' }]} />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="post_only_safety" label={<>安全单只做 Maker（Post Only）{scopeTag('next_round')}</>} valuePropName="checked">
          <Switch checkedChildren="开启" unCheckedChildren="关闭" />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="entry_rsi_enabled" label={<>入场 RSI 过滤{scopeTag('next_round')}</>} extra={`开启后等待 ${direction === 'SHORT' ? 'RSI ≥ 阈值' : 'RSI ≤ 阈值'} 才开启新轮首单`} valuePropName="checked">
          <Switch checkedChildren="启用" unCheckedChildren="关闭" />
        </Form.Item>
      </Col>
      {rsiEnabled && <>
        <Col xs={24} md={8}>
          <Form.Item name="entry_rsi_interval" label="RSI K线周期" rules={[{ required: true }]}>
            <Select options={rsiIntervalOptions} />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name="entry_rsi_period" label="RSI 周期 (2–100)" rules={[{ required: true }, fieldValidator('entry_rsi_period')]}>
            <InputNumber min={2} max={100} precision={0} className="full-width-input" />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name="entry_rsi_threshold" label={`触发阈值 (${direction === 'SHORT' ? '≥' : '≤'})`} rules={[{ required: true, message: '请输入阈值' }, fieldValidator('entry_rsi_threshold')]}>
            <InputNumber stringMode min="1" max="99" className="full-width-input" />
          </Form.Item>
        </Col>
      </>}
      <Col xs={24} md={12}>
        <Form.Item name="trend_ema_enabled" label={<>大周期趋势 EMA 过滤{scopeTag('next_round')}</>} extra={`开启后仅在价格${direction === 'SHORT' ? '低于' : '高于'}大周期 EMA 时开启新轮，避免逆势接飞刀`} valuePropName="checked">
          <Switch checkedChildren="启用" unCheckedChildren="关闭" />
        </Form.Item>
      </Col>
      {trendEmaEnabled && <>
        <Col xs={24} md={6}>
          <Form.Item name="trend_ema_interval" label="趋势 K 线周期" rules={[{ required: true }]}>
            <Select options={rsiIntervalOptions} />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name="trend_ema_period" label="EMA 周期 (5–500)" rules={[{ required: true }, fieldValidator('trend_ema_period')]}>
            <InputNumber min={5} max={500} precision={0} className="full-width-input" />
          </Form.Item>
        </Col>
      </>}
    </Row>
  </Card>;
}

export function PairMartingaleRiskSection({ adding, form }: { adding: boolean; form: FormInstance<FormValues> }) {
  const scopeTag = adding ? null : <Tag color="green" style={{ marginLeft: 6 }}>立即生效</Tag>;
  const fieldValidator = (fieldKey: string) => () => ({
    validator: () => {
      const err = validateMartingaleConfigFieldErrors(toMartingaleConfig(form.getFieldsValue(true)))[fieldKey];
      return err ? Promise.reject(new Error(err)) : Promise.resolve();
    },
  });

  return <div className="config-risk-grid">
    <div className="config-risk-col">
      <Card title="止盈与轮次控制">
        <Row gutter={[20, 16]}>
          <Col span={24}>
            <Form.Item name="take_profit_pct" label={<>止盈比例（%）{scopeTag}</>} dependencies={['trailing_tp_callback_pct']} extra="相对当前持仓均价的盈利目标百分比" rules={[{ required: true, message: '请输入止盈比例' }, fieldValidator('take_profit_pct')]}>
              <InputNumber stringMode min="0" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="trailing_tp_callback_pct" label={<>追踪止盈回调幅度（%，留空关闭）{scopeTag}</>} dependencies={['take_profit_pct']} extra="触及止盈线后激活追踪，回撤该幅度时市价平仓；须严格小于止盈比例" rules={[fieldValidator('trailing_tp_callback_pct')]}>
              <InputNumber stringMode min="0" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="auto_restart" label={<>止盈后自动开启下一轮{scopeTag}</>} valuePropName="checked">
              <Switch checkedChildren="自动开新轮" unCheckedChildren="止盈后暂停" />
            </Form.Item>
          </Col>
        </Row>
      </Card>
    </div>
    <div className="config-risk-col">
      <Card title="硬止损与仓位保护">
        <Row gutter={[20, 16]}>
          <Col span={24}>
            <Form.Item name="stop_loss_pct" label={<>全轮硬止损比例（%，留空关闭）{scopeTag}</>} dependencies={['price_deviation_pct', 'step_scale', 'max_safety_orders', 'direction']} extra="相对首单价格的最大不利偏离；若启用，须严格大于最后 1 档安全单累计偏离" rules={[fieldValidator('stop_loss_pct')]}>
              <InputNumber stringMode min="0" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="stop_after_stop_loss" label={<>触发硬止损后暂停策略{scopeTag}</>} extra="强烈建议开启，防止极端单边行情连续止损" valuePropName="checked">
              <Switch checkedChildren="止损后暂停" unCheckedChildren="允许新轮" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="stop_loss_cooldown_bars" label={<>止损后冷却 K 线根数（0 关闭）{scopeTag}</>} extra="允许止损后自动新开轮时，需额外等待该数量 K 线收线再开下一轮" rules={[fieldValidator('stop_loss_cooldown_bars')]}>
              <InputNumber min={0} max={200} precision={0} className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="max_position_usdc" label={<>最大持仓名义价值（可选）{scopeTag}</>} rules={[{ validator: (_, value) => value == null || value === '' || (isPositiveDecimal(value) && !exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE)) ? Promise.resolve() : Promise.reject(new Error('请输入合法的正数持仓上限')) }]}>
              <InputNumber stringMode min="0" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="min_liquidation_distance_pct" label={<>强平距离阈值（%，可选）{scopeTag}</>} rules={[{ validator: (_, value) => value == null || value === '' || isPercentDecimal(value) ? Promise.resolve() : Promise.reject(new Error('请输入大于 0 且小于 100 的百分比')) }]}>
              <InputNumber stringMode min="0" max="100" className="full-width-input" />
            </Form.Item>
          </Col>
        </Row>
      </Card>
    </div>
  </div>;
}

export function PairTrendParamsSection({
  adding,
  holdingPosition,
  form,
  effectiveMarkRef,
  stepSize,
  minQty,
  minNotional,
}: {
  adding: boolean;
  holdingPosition: boolean;
  form: FormInstance<FormValues>;
  effectiveMarkRef: RefObject<string | undefined>;
  stepSize: string | undefined;
  minQty: string | undefined;
  minNotional: string | undefined;
}) {
  const tplType = Form.useWatch(['template', 'template'], form) ?? 'donchian';
  const sizingMode = Form.useWatch(['sizing', 'mode'], form) ?? 'fixed_notional';
  const adxEnabled = Boolean(Form.useWatch('adx_filter_enabled', form));
  const lockCore = !adding && holdingPosition;
  const trendFieldValidator = (fieldKey: string) => () => ({
    validator: () => {
      const err = validateTrendConfigFieldErrors(toTrendConfig(form.getFieldsValue(true)))[fieldKey];
      return err ? Promise.reject(new Error(err)) : Promise.resolve();
    },
  });

  return <Card title="CTA 趋势信号与定仓">
    {lockCore && (
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        title="当前持有 CTA 持仓，信号模板、信号周期和交易方向已锁定；平仓后可修改。风控及移动止损参数仍可热更新。"
      />
    )}
    <Row gutter={[20, 16]}>
      <Col xs={24} md={12}>
        <Form.Item name="kline_interval" label="信号 K 线周期" extra="所有入场/反转/离场信号仅在该周期收线时评估" rules={[{ required: true }]}>
          <Select options={trendIntervalOptions} disabled={lockCore} />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name={['template', 'template']} label="趋势信号模板" rules={[{ required: true }]}>
          <Select
            disabled={lockCore}
            options={[
              { value: 'donchian', label: '唐奇安通道突破 (Donchian)' },
              { value: 'dual_ema', label: '双 EMA 均线交叉 (Dual EMA)' },
              { value: 'supertrend', label: '超级趋势 (Supertrend)' },
            ]}
          />
        </Form.Item>
      </Col>
      {tplType === 'donchian' && <>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'entry_period']} label="突破入场周期" dependencies={[['template', 'exit_period']]} rules={[{ required: true }, trendFieldValidator('template.entry_period')]}>
            <InputNumber min={2} max={500} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'exit_period']} label="反向离场周期" dependencies={[['template', 'entry_period']]} rules={[{ required: true }, trendFieldValidator('template.exit_period')]}>
            <InputNumber min={1} max={500} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'filter_ema_period']} label="EMA 趋势过滤（可选）" extra="留空关闭；如 100" rules={[trendFieldValidator('template.filter_ema_period')]}>
            <InputNumber min={5} max={500} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
      </>}
      {tplType === 'dual_ema' && <>
        <Col xs={24} md={6}>
          <Form.Item name={['template', 'fast_period']} label="快线 EMA" dependencies={[['template', 'slow_period']]} rules={[{ required: true }, trendFieldValidator('template.fast_period')]}>
            <InputNumber min={2} max={100} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['template', 'slow_period']} label="慢线 EMA" dependencies={[['template', 'fast_period']]} rules={[{ required: true }, trendFieldValidator('template.slow_period')]}>
            <InputNumber min={3} max={500} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['template', 'min_spread_pct']} label="最小均线差 (%)" rules={[{ required: true }, trendFieldValidator('template.min_spread_pct')]}>
            <InputNumber stringMode min="0" max="10" className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['template', 'cooldown_bars']} label="止损冷却柱数" rules={[{ required: true }, trendFieldValidator('template.cooldown_bars')]}>
            <InputNumber min={0} max={20} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
      </>}
      {tplType === 'supertrend' && <>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'atr_period']} label="Supertrend ATR" rules={[{ required: true }, trendFieldValidator('template.atr_period')]}>
            <InputNumber min={2} max={100} precision={0} className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'multiplier']} label="通道乘数" rules={[{ required: true }, trendFieldValidator('template.multiplier')]}>
            <InputNumber stringMode min="0.5" max="10" className="full-width-input" disabled={lockCore} />
          </Form.Item>
        </Col>
        <Col xs={24} md={8}>
          <Form.Item name={['template', 'stop_mode']} label="初始止损联动方式" rules={[{ required: true }]}>
            <Select
              disabled={lockCore}
              options={[
                { value: 'tighter_of_both', label: supertrendStopModeLabel.tighter_of_both },
                { value: 'supertrend_band', label: supertrendStopModeLabel.supertrend_band },
                { value: 'fixed_atr_mult', label: supertrendStopModeLabel.fixed_atr_mult },
              ]}
            />
          </Form.Item>
        </Col>
      </>}
      <Col xs={24} md={12}>
        <Form.Item name={['sizing', 'mode']} label="单笔仓位计算方式" rules={[{ required: true }]}>
          <Select
            options={[
              { value: 'fixed_notional', label: '固定名义价值下单' },
              { value: 'fixed_risk_atr', label: 'ATR 等风险定仓' },
            ]}
          />
        </Form.Item>
      </Col>
      <Col xs={24} md={12}>
        <Form.Item name="adx_filter_enabled" label="ADX 震荡过滤" extra="低于最小趋势强度阈值时抑制新开仓/反手（不拦截平仓）" valuePropName="checked">
          <Switch checkedChildren="启用" unCheckedChildren="关闭" />
        </Form.Item>
      </Col>
      {adxEnabled && <>
        <Col xs={24} md={12}>
          <Form.Item name="adx_period" label="ADX 周期 (2–100)" rules={[{ required: true }, trendFieldValidator('adx_period')]}>
            <InputNumber min={2} max={100} precision={0} className="full-width-input" />
          </Form.Item>
        </Col>
        <Col xs={24} md={12}>
          <Form.Item name="adx_min_adx" label="ADX 最小趋势强度 (0–100)" rules={[{ required: true }, trendFieldValidator('adx_min_adx')]}>
            <InputNumber stringMode min="0" max="100" className="full-width-input" />
          </Form.Item>
        </Col>
      </>}
      {sizingMode === 'fixed_notional' ? (
        <Col xs={24} md={12}>
          <Form.Item
            name={['sizing', 'order_usdc']}
            label="单笔开仓名义价值（报价资产）"
            dependencies={['symbol']}
            rules={[
              { required: true, message: '请输入单笔开仓金额' },
              () => ({
                validator: (_, value) => {
                  if (value == null || value === '') return Promise.resolve();
                  if (!isPositiveDecimal(value)) return Promise.reject(new Error('开仓金额必须大于 0'));
                  const error = orderAmountError(value, effectiveMarkRef.current, { stepSize, minQty, minNotional });
                  return error ? Promise.reject(new Error(error)) : Promise.resolve();
                },
              }),
            ]}
          >
            <InputNumber stringMode min="0" className="full-width-input" />
          </Form.Item>
        </Col>
      ) : <>
        <Col xs={24} md={6}>
          <Form.Item name={['sizing', 'risk_usdc']} label="单笔最大风险金额" extra="按 ATR 止损距离反算张数" rules={[{ required: true }, trendFieldValidator('sizing.risk_usdc')]}>
            <InputNumber stringMode min="0" className="full-width-input" />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['sizing', 'atr_period']} label="定仓 ATR 周期" rules={[{ required: true }, trendFieldValidator('sizing.atr_period')]}>
            <InputNumber min={2} max={100} precision={0} className="full-width-input" />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['sizing', 'stop_atr_mult']} label="风险止损倍数 (ATR)" rules={[{ required: true }, trendFieldValidator('sizing.stop_atr_mult')]}>
            <InputNumber stringMode min="0.5" max="10" className="full-width-input" />
          </Form.Item>
        </Col>
        <Col xs={24} md={6}>
          <Form.Item name={['sizing', 'max_position_usdc']} label="单笔风险仓位上限" rules={[{ required: true }, trendFieldValidator('sizing.max_position_usdc')]}>
            <InputNumber stringMode min="0" className="full-width-input" />
          </Form.Item>
        </Col>
      </>}
    </Row>
  </Card>;
}

export function PairTrendRiskSection({ form }: { form: FormInstance<FormValues> }) {
  const trendFieldValidator = (fieldKey: string) => () => ({
    validator: () => {
      const err = validateTrendConfigFieldErrors(toTrendConfig(form.getFieldsValue(true)))[fieldKey];
      return err ? Promise.reject(new Error(err)) : Promise.resolve();
    },
  });
  return <div className="config-risk-grid">
    <div className="config-risk-col">
      <Card title="ATR 初始止损与移动止损">
        <Row gutter={[20, 16]}>
          <Col xs={24} md={12}>
            <Form.Item name="atr_period" label="风控 ATR 周期" rules={[{ required: true }, trendFieldValidator('atr_period')]}>
              <InputNumber min={2} max={100} precision={0} className="full-width-input" />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item name="stop_atr_mult" label="初始止损 ATR 倍数（可选）" extra="实盘同步挂载 closePosition STOP_MARKET" rules={[trendFieldValidator('stop_atr_mult')]}>
              <InputNumber stringMode min="0.5" max="15" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item name="trailing_activation_pct" label="移动止损激活门槛（%，可选）" extra="留空则入场即开始移动保护" rules={[trendFieldValidator('trailing_activation_pct')]}>
              <InputNumber stringMode min="0" max="100" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item name="trailing_callback_pct" label="百分比回撤移动止损（%，可选）" extra="相对浮盈极值回撤百分比触发" rules={[trendFieldValidator('trailing_callback_pct')]}>
              <InputNumber stringMode min="0" max="50" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item name="trailing_atr_mult" label="ATR 吊灯移动止损倍数（可选）" extra="同时填回调%与吊灯倍数时取更紧保护" rules={[trendFieldValidator('trailing_atr_mult')]}>
              <InputNumber stringMode min="0.5" max="15" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col xs={24} md={12}>
            <Form.Item name="sl_update_debounce_pct" label="STOP_MARKET 改单防抖阈值（%）" extra="新止损位改善幅度不足该阈值时不改挂单，节省频率" rules={[{ required: true }, trendFieldValidator('sl_update_debounce_pct')]}>
              <InputNumber stringMode min="0.01" max="10" className="full-width-input" />
            </Form.Item>
          </Col>
        </Row>
      </Card>
    </div>
    <div className="config-risk-col">
      <Card title="趋势风控上限与保护">
        <Row gutter={[20, 16]}>
          <Col span={24}>
            <Form.Item name="max_position_usdc" label="最大持仓名义价值（可选）" extra="限制单笔开仓或双向反手后的目标持仓上限，留空表示不限" rules={[{ validator: (_, value) => value == null || value === '' || (isPositiveDecimal(value) && !exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE)) ? Promise.resolve() : Promise.reject(new Error('请输入大于 0 且在允许范围内的持仓上限')) }]}>
              <InputNumber stringMode min="0" className="full-width-input" />
            </Form.Item>
          </Col>
          <Col span={24}>
            <Form.Item name="min_liquidation_distance_pct" label="强平距离阈值（%，可选）" extra="标记价距强平价过近时阻止新信号开仓（平仓信号与止损不受阻）" rules={[{ validator: (_, value) => value == null || value === '' || isPercentDecimal(value) ? Promise.resolve() : Promise.reject(new Error('请输入大于 0 且小于 100 的百分比')) }]}>
              <InputNumber stringMode min="0" max="100" className="full-width-input" />
            </Form.Item>
          </Col>
        </Row>
        <div className="settings-card-footer config-card-note">
          <p className="muted">恢复运行后的首根已收 K 线会先作为防追高冷却（只更新指标与追踪止损，不开新仓），并拒绝使用未收线 K 线发信号。</p>
        </div>
      </Card>
    </div>
  </div>;
}

export function PairRiskAndRangeSection() {
  return <div className="config-risk-grid">
    <div className="config-risk-col">
      <Card title="仓位限制">
        <Row gutter={[20, 16]}>
          <Col span={24}><Form.Item name="max_position_usdc" label="最大持仓名义价值" extra={<div className="field-help"><p><strong>注意：</strong>留空表示不设置；选择暂停策略或仅撤销开仓单时须填写大于 0 的上限。</p></div>} dependencies={['pause_on_max_position', 'cancel_opening_on_max_position']} rules={[({ getFieldValue }) => ({ validator: (_, value) => { const pause = Boolean(getFieldValue('pause_on_max_position')); const cancelOpening = Boolean(getFieldValue('cancel_opening_on_max_position')); if (pause || cancelOpening) { if (!isPositiveDecimal(value)) return Promise.reject(new Error(pause ? '暂停策略需要大于 0 的持仓上限' : '撤销开仓单需要大于 0 的持仓上限')); return exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE) ? Promise.reject(new Error('最大持仓金额超出允许上限')) : Promise.resolve(); } if (value == null || value === '') return Promise.resolve(); if (!isPositiveDecimal(value)) return Promise.reject(new Error('请输入大于 0 的持仓上限')); return exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE) ? Promise.reject(new Error('最大持仓金额超出允许上限')) : Promise.resolve(); } })]}><InputNumber stringMode min="0" className="full-width-input" /></Form.Item></Col>
          <Col span={24}><Form.Item name="pause_on_max_position" label="持仓上限处理方式" extra={<div className="field-help"><p><strong>触发条件：</strong>选择暂停策略时，当前持仓名义价值达到上限，或下一笔完整开仓单成交后预计超过上限。</p><p><strong>执行动作：</strong>暂停策略并尝试撤销机器人挂单；限制开仓会保留平仓订单。</p><p><strong>恢复：</strong>暂停后需手动恢复。</p><p><strong>注意：</strong>撤单可能失败，请检查交易所挂单。仅挂单占用额度不会触发暂停。</p></div>} valuePropName="checked"><Switch checkedChildren="暂停策略" unCheckedChildren="限制开仓" /></Form.Item></Col>
          <Col span={24}><Form.Item name="cancel_opening_on_max_position" label="达到上限时仅撤开仓单" extra={<div className="field-help"><p><strong>触发条件：</strong>开启后，持仓名义价值达到上限。</p><p><strong>执行动作：</strong>只撤销开仓方向的挂单，策略保持运行并继续维护平仓单。</p><p><strong>恢复：</strong>回落到上限以下后自动恢复开仓。</p><p><strong>注意：</strong>与「暂停策略」互斥，开启一项会关闭另一项。</p></div>} valuePropName="checked"><Switch checkedChildren="撤开仓单" unCheckedChildren="关闭" /></Form.Item></Col>
          <Col span={24}><Form.Item name="min_liquidation_distance_pct" label="强平距离阈值（%）" extra={<div className="field-help"><p><strong>触发条件：</strong>双向持仓模式下，当前策略方向对应仓位腿的标记价格距强平价不超过该百分比（占标记价）时。</p><p><strong>执行动作：</strong>只撤销开仓方向的挂单并保持运行，继续维护平仓单。</p><p><strong>恢复：</strong>距离回升后自动恢复开仓。</p><p><strong>注意：</strong>留空表示不启用。依赖交易所按持仓腿返回的独立强平价，模拟盘或无强平价时不生效。</p></div>} rules={[{ validator: (_, value) => value == null || value === '' || isPercentDecimal(value) ? Promise.resolve() : Promise.reject(new Error('请输入大于 0 且小于 100 的百分比')) }]}><InputNumber stringMode min="0" max="100" className="full-width-input" /></Form.Item></Col>
        </Row>
      </Card>
    </div>
    <div className="config-risk-col">
      <Card title="价格范围与订单">
        <Row gutter={[20, 16]}>
          <Col span={24}><Form.Item name="min_price" label="最低价格（可选）" dependencies={['max_price']} rules={[({ getFieldValue }) => ({ validator: (_, value) => { const error = priceRangeError('min', value, getFieldValue('max_price')); return error ? Promise.reject(new Error(error)) : Promise.resolve(); } })]}><InputNumber stringMode min="0" className="full-width-input" /></Form.Item></Col>
          <Col span={24}><Form.Item name="max_price" label="最高价格（可选）" dependencies={['min_price']} rules={[({ getFieldValue }) => ({ validator: (_, value) => { const error = priceRangeError('max', getFieldValue('min_price'), value); return error ? Promise.reject(new Error(error)) : Promise.resolve(); } })]}><InputNumber stringMode min="0" className="full-width-input" /></Form.Item></Col>
        </Row>
        <div className="settings-card-footer config-card-note"><p className="muted">订单仅作为挂单成交（Post Only）；如果订单会立即成交，交易所会拒绝该订单。</p></div>
      </Card>
    </div>
  </div>;
}

function DirtySaveBarStatus({
  form,
  cacheKey,
  baseline,
}: {
  form: FormInstance<FormValues>;
  cacheKey: string | undefined;
  baseline: { key: string; config: GridConfig & { strategy_type?: StrategyType; martingale_config?: MartingaleConfig | null; trend_config?: TrendConfig | null } } | null;
}) {
  const watched = Form.useWatch([], form) as FormValues | undefined;
  const deferredWatched = useDeferredValue(watched);
  const [showChanges, setShowChanges] = useState(false);
  useEffect(() => {
    setShowChanges(false);
  }, [cacheKey]);
  const isMartingale = baseline?.config.strategy_type === 'martingale' || !!baseline?.config.martingale_config;
  const isTrend = baseline?.config.strategy_type === 'trend' || !!baseline?.config.trend_config;
  const pendingGrid = !isMartingale && !isTrend && deferredWatched && baseline && baseline.key === cacheKey
    ? diffGridConfig(baseline.config, { ...deferredWatched, direction: deferredWatched.direction === 'SHORT' ? 'SHORT' : 'LONG' })
    : [];
  const pendingMg = isMartingale && deferredWatched && baseline && baseline.key === cacheKey && baseline.config.martingale_config
    ? diffMartingaleConfig(baseline.config.martingale_config, toMartingaleConfig(deferredWatched))
    : [];
  const pendingTrend = isTrend && deferredWatched && baseline && baseline.key === cacheKey && baseline.config.trend_config
    ? diffTrendConfig(baseline.config.trend_config, toTrendConfig(deferredWatched))
    : [];
  const count = isMartingale ? pendingMg.length : isTrend ? pendingTrend.length : pendingGrid.length;
  const expanded = showChanges && count > 0;
  return <div className="save-bar-status">
    <span className="muted" role="status">{count ? `已修改 ${count} 项` : '有未保存的修改'}</span>
    {count > 0 && <Button type="link" size="small" aria-expanded={expanded} aria-controls="pending-changes" onClick={() => setShowChanges(value => !value)}>{expanded ? '收起' : '查看'}</Button>}
    {expanded && <ul id="pending-changes" className="save-bar-changes">
      {isMartingale
        ? pendingMg.map(change => (
          <li key={change.key} className={change.risky ? 'confirm-risky' : undefined}>
            <span>{change.label}（{change.scope === 'immediate' ? '立即生效' : '下一轮生效'}）</span>
            <span><s>{change.before}</s> → <strong>{change.after}</strong></span>
          </li>
        ))
        : isTrend
          ? pendingTrend.map(change => (
            <li key={change.key} className={change.risky ? 'confirm-risky' : undefined}>
              <span>{change.label}</span>
              <span><s>{change.before}</s> → <strong>{change.after}</strong></span>
            </li>
          ))
          : pendingGrid.map(change => (
            <li key={change.key} className={change.risky ? 'confirm-risky' : undefined}>
              <span>{change.label}</span>
              <span><s>{change.before}</s> → <strong>{change.after}</strong></span>
            </li>
          ))}
    </ul>}
  </div>;
}

export function SaveBarStatus({
  form,
  adding,
  dirty,
  cacheKey,
  baseline,
}: {
  form: FormInstance<FormValues>;
  adding: boolean;
  dirty: boolean;
  cacheKey: string | undefined;
  baseline: { key: string; config: GridConfig & { strategy_type?: StrategyType; martingale_config?: MartingaleConfig | null; trend_config?: TrendConfig | null } } | null;
}) {
  if (!adding && dirty) return <DirtySaveBarStatus form={form} cacheKey={cacheKey} baseline={baseline} />;
  return <div className="save-bar-status">
    <span className="muted" role="status">{dirty ? '有未保存的修改' : adding ? '确认参数后保存并添加交易对' : '所有修改已保存'}</span>
  </div>;
}
