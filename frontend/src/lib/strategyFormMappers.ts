import { defaultMartingaleConfig } from './martingalePreview';
import { defaultTrendConfig } from './trendPreview';
import type { BacktestRoutePrefill } from './backtest';
import type {
  GridConfig,
  MartingaleBaseOrderType,
  MartingaleConfig,
  StrategyType,
  TrendConfig,
  TrendDirectionMode,
  TrendSizingMode,
  TrendTemplateConfig,
} from './types';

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

const optStr = (value: unknown): string | null =>
  value != null && String(value).trim() !== '' ? String(value).trim() : null;

export function toMartingaleConfig(values: Partial<FormValues>): MartingaleConfig {
  const direction: 'LONG' | 'SHORT' = values.direction === 'SHORT' ? 'SHORT' : 'LONG';
  const entryRsiEnabled = Boolean(values.entry_rsi_enabled);
  const trendEmaEnabled = Boolean(values.trend_ema_enabled);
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
    trailing_tp_callback_pct: optStr(values.trailing_tp_callback_pct),
    stop_loss_pct: optStr(values.stop_loss_pct),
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
    max_position_usdc: optStr(values.max_position_usdc),
    min_liquidation_distance_pct: optStr(values.min_liquidation_distance_pct),
  };
}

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
    direction: prefill.direction === 'SHORT' ? 'SHORT' : 'LONG',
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
