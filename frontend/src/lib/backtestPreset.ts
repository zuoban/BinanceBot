import {
  BACKTEST_INTERVAL_OPTIONS,
  MAX_WEB_BACKTEST_DAYS,
  buildBacktestPrefillFromGrid,
  buildBacktestPrefillFromMartingale,
  buildBacktestPrefillFromTrend,
  type BacktestRoutePrefill,
} from './backtest';
import { parseSignedDecimal, parseUnsignedDecimal } from './decimal';
import { directionLabel, trendTemplateLabel } from './format';
import { gridIntervalError, orderAmountError, priceRangeError } from './gridPreview';
import { defaultMartingaleConfig, validateMartingaleConfigClient } from './martingalePreview';
import { defaultTrendConfig, validateTrendConfig } from './trendPreview';
import type {
  AdxFilterConfig,
  MartingaleBaseOrderType,
  MartingaleConfig,
  RsiFilterConfig,
  StrategyType,
  SupertrendStopMode,
  TrendConfig,
  TrendDirectionMode,
  TrendEmaFilterConfig,
  TrendSizingMode,
  TrendTemplateConfig,
} from './types';

export const BACKTEST_PRESET_SCHEMA_VERSION = 1;
export const MAX_PRESET_FILE_BYTES = 256 * 1024;

const ALLOWED_INTERVALS = new Set<string>(BACKTEST_INTERVAL_OPTIONS.map(opt => opt.value));
const ALLOWED_FILTER_INTERVALS = new Set(['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d']);
const SYMBOL_PATTERN = /^[A-Za-z0-9_-]{2,32}$/;

export interface BacktestPlaybackPreset {
  interval?: string;
  days?: number;
  capital?: string;
  maker_fee_pct?: string;
  taker_fee_pct?: string;
  slippage_bps?: string;
  funding_rate_pct?: string;
}

export interface BacktestGridPreset {
  direction: 'LONG' | 'SHORT';
  grid_interval: string;
  order_amount_usdc: string;
  buy_window: number;
  sell_window: number;
  min_price: string | null;
  max_price: string | null;
  max_position_usdc: string | null;
  pause_on_max_position: boolean;
  cancel_opening_on_max_position: boolean;
}

export interface BacktestStrategyPreset {
  schema_version: typeof BACKTEST_PRESET_SCHEMA_VERSION;
  exported_at: string;
  strategy_type: StrategyType;
  symbol?: string;
  backtest?: BacktestPlaybackPreset;
  grid_config?: BacktestGridPreset;
  martingale_config?: MartingaleConfig;
  trend_config?: TrendConfig;
}

export interface ParsedBacktestPreset {
  strategy_type: StrategyType;
  symbol?: string;
  prefill: BacktestRoutePrefill;
  backtest?: BacktestPlaybackPreset;
  summary: string;
}

type ParseResult = { ok: true; data: ParsedBacktestPreset } | { ok: false; error: string };

export function buildBacktestStrategyPreset(input: {
  strategyType: StrategyType;
  symbol?: string;
  backtest?: BacktestPlaybackPreset;
  gridConfig?: BacktestGridPreset;
  martingaleConfig?: MartingaleConfig;
  trendConfig?: TrendConfig;
  exportedAt?: string;
}): BacktestStrategyPreset {
  const cleanSymbol = input.symbol?.trim().toUpperCase();
  const base: BacktestStrategyPreset = {
    schema_version: BACKTEST_PRESET_SCHEMA_VERSION,
    exported_at: input.exportedAt ?? new Date().toISOString(),
    strategy_type: input.strategyType,
    ...(cleanSymbol ? { symbol: cleanSymbol } : {}),
    ...(input.backtest ? { backtest: input.backtest } : {}),
  };
  if (input.strategyType === 'martingale' && input.martingaleConfig) {
    return { ...base, martingale_config: input.martingaleConfig };
  }
  if (input.strategyType === 'trend' && input.trendConfig) {
    return { ...base, trend_config: input.trendConfig };
  }
  return { ...base, ...(input.gridConfig ? { grid_config: input.gridConfig } : {}) };
}

export function backtestPresetFilename(preset: Pick<BacktestStrategyPreset, 'symbol' | 'strategy_type'>, now = new Date()): string {
  const sym = (preset.symbol?.trim().toUpperCase() || 'strategy').replaceAll(/[^A-Za-z0-9_-]/g, '');
  const pad = (n: number) => String(n).padStart(2, '0');
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  return `backtest-${sym}-${preset.strategy_type}-${stamp}.json`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asUnsignedDecimal(value: unknown): string | null {
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || value < 0) return null;
    const text = String(value);
    return parseUnsignedDecimal(text) ? text : null;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed && parseUnsignedDecimal(trimmed) ? trimmed : null;
  }
  return null;
}

function asOptionalUnsignedDecimal(value: unknown): { ok: true; value: string | null } | { ok: false } {
  if (value === null || value === undefined || value === '') {
    return { ok: true, value: null };
  }
  const parsed = asUnsignedDecimal(value);
  return parsed !== null ? { ok: true, value: parsed } : { ok: false };
}

function asSignedDecimal(value: unknown): string | null {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return null;
    const text = String(value);
    return parseSignedDecimal(text) ? text : null;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed && parseSignedDecimal(trimmed) ? trimmed : null;
  }
  return null;
}

function asInt(value: unknown): number | null {
  if (typeof value === 'number') {
    return Number.isInteger(value) ? value : null;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!/^-?\d+$/.test(trimmed)) return null;
    const n = Number(trimmed);
    return Number.isSafeInteger(n) ? n : null;
  }
  return null;
}

function inferStrategyType(root: Record<string, unknown>): StrategyType | null {
  if (root.strategy_type === 'grid' || root.strategy_type === 'martingale' || root.strategy_type === 'trend') {
    return root.strategy_type;
  }
  if (root.strategy_type !== undefined) return null;
  if (isRecord(root.martingale_config)) return 'martingale';
  if (isRecord(root.trend_config)) return 'trend';
  if (isRecord(root.grid_config) || root.grid_interval !== undefined) return 'grid';
  return null;
}

function parseBacktestPlayback(raw: unknown): { ok: true; value?: BacktestPlaybackPreset } | { ok: false; error: string } {
  if (raw === undefined || raw === null) return { ok: true, value: undefined };
  if (!isRecord(raw)) return { ok: false, error: '回测周期与费用配置格式错误' };

  const out: BacktestPlaybackPreset = {};
  if (raw.interval !== undefined) {
    if (typeof raw.interval !== 'string' || !ALLOWED_INTERVALS.has(raw.interval.trim())) {
      return { ok: false, error: '不支持的回测 K 线周期' };
    }
    out.interval = raw.interval.trim();
  }
  if (raw.days !== undefined) {
    const days = asInt(raw.days);
    if (days === null || days < 1 || days > MAX_WEB_BACKTEST_DAYS) {
      return { ok: false, error: `回测天数必须在 1–${MAX_WEB_BACKTEST_DAYS} 之间` };
    }
    out.days = days;
  }
  if (raw.capital !== undefined) {
    const capital = asUnsignedDecimal(raw.capital);
    const parsed = capital ? parseUnsignedDecimal(capital) : null;
    if (!capital || !parsed || parsed.n <= 0n) {
      return { ok: false, error: '回测初始资金必须大于 0' };
    }
    out.capital = capital;
  }
  if (raw.maker_fee_pct !== undefined) {
    const fee = asUnsignedDecimal(raw.maker_fee_pct);
    if (!fee) return { ok: false, error: 'Maker 费率必须为非负数字' };
    out.maker_fee_pct = fee;
  }
  if (raw.taker_fee_pct !== undefined) {
    const fee = asUnsignedDecimal(raw.taker_fee_pct);
    if (!fee) return { ok: false, error: 'Taker 费率必须为非负数字' };
    out.taker_fee_pct = fee;
  }
  if (raw.slippage_bps !== undefined) {
    const slippage = asUnsignedDecimal(raw.slippage_bps);
    if (!slippage) return { ok: false, error: '滑点设置必须为非负数字' };
    out.slippage_bps = slippage;
  }
  if (raw.funding_rate_pct !== undefined) {
    const funding = asSignedDecimal(raw.funding_rate_pct);
    if (!funding) return { ok: false, error: '资金费率格式无效' };
    out.funding_rate_pct = funding;
  }
  return { ok: true, value: Object.keys(out).length > 0 ? out : undefined };
}

function parseGridPreset(raw: unknown, symbol?: string): { ok: true; prefill: BacktestRoutePrefill; summary: string } | { ok: false; error: string } {
  if (!isRecord(raw)) return { ok: false, error: '缺少有效的 grid_config 网格参数对象' };
  const direction = raw.direction === 'LONG' || raw.direction === 'SHORT' ? raw.direction : null;
  if (!direction) return { ok: false, error: '网格方向必须为 LONG 或 SHORT' };

  const gridInterval = asUnsignedDecimal(raw.grid_interval);
  const intervalErr = gridInterval ? gridIntervalError(gridInterval) : '网格间距必须大于 0';
  if (!gridInterval || intervalErr) {
    return { ok: false, error: intervalErr || '网格间距格式无效' };
  }

  const orderAmount = asUnsignedDecimal(raw.order_amount_usdc);
  const amountErr = orderAmount ? orderAmountError(orderAmount) : '每格金额必须大于 0';
  if (!orderAmount || amountErr) {
    return { ok: false, error: amountErr || '每格金额格式无效' };
  }

  const buyWindow = asInt(raw.buy_window);
  const sellWindow = asInt(raw.sell_window);
  if (buyWindow === null || buyWindow < 1 || buyWindow > 50 || sellWindow === null || sellWindow < 1 || sellWindow > 50) {
    return { ok: false, error: '买单/卖单窗口数量必须在 1–50 之间' };
  }

  const minPriceRes = asOptionalUnsignedDecimal(raw.min_price);
  const maxPriceRes = asOptionalUnsignedDecimal(raw.max_price);
  const maxPosRes = asOptionalUnsignedDecimal(raw.max_position_usdc);
  if (!minPriceRes.ok || !maxPriceRes.ok || !maxPosRes.ok) {
    return { ok: false, error: '价格上下限或持仓上限格式无效' };
  }
  const minRangeErr = priceRangeError('min', minPriceRes.value, maxPriceRes.value);
  const maxRangeErr = priceRangeError('max', minPriceRes.value, maxPriceRes.value);
  if (minRangeErr || maxRangeErr) {
    return { ok: false, error: minRangeErr || maxRangeErr || '价格区间设置无效' };
  }
  if (maxPosRes.value) {
    const parsedMax = parseUnsignedDecimal(maxPosRes.value);
    if (!parsedMax || parsedMax.n <= 0n) {
      return { ok: false, error: '最大持仓名义价值必须大于 0' };
    }
  }

  const pauseOnMax = typeof raw.pause_on_max_position === 'boolean' ? raw.pause_on_max_position : true;
  const cancelOnMax = typeof raw.cancel_opening_on_max_position === 'boolean' ? raw.cancel_opening_on_max_position : false;
  if (pauseOnMax && cancelOnMax) {
    return { ok: false, error: '「达到上限暂停策略」与「仅撤开仓单」不能同时启用' };
  }
  if ((pauseOnMax || cancelOnMax) && !maxPosRes.value) {
    return { ok: false, error: '启用持仓上限动作时必须填写最大持仓名义价值' };
  }

  const prefill = buildBacktestPrefillFromGrid({
    ...(symbol ? { symbol } : {}),
    direction,
    grid_interval: gridInterval,
    order_amount_usdc: orderAmount,
    buy_window: buyWindow,
    sell_window: sellWindow,
    min_price: minPriceRes.value,
    max_price: maxPriceRes.value,
    max_position_usdc: maxPosRes.value,
    pause_on_max_position: pauseOnMax,
    cancel_opening_on_max_position: cancelOnMax,
  });
  const label = `${symbol ? `${symbol} · ` : ''}网格策略（${directionLabel(direction)}）`;
  return { ok: true, prefill, summary: label };
}

function parseRsiFilter(raw: unknown): { ok: true; value: RsiFilterConfig | null } | { ok: false; error: string } {
  if (raw === null || raw === undefined) return { ok: true, value: null };
  if (!isRecord(raw)) return { ok: false, error: 'entry_rsi 格式错误' };
  const interval = typeof raw.interval === 'string' ? raw.interval.trim() : '';
  const period = asInt(raw.period);
  const threshold = asUnsignedDecimal(raw.threshold);
  if (!ALLOWED_FILTER_INTERVALS.has(interval)) return { ok: false, error: '不支持的 RSI K 线周期' };
  if (period === null || threshold === null) return { ok: false, error: 'RSI 周期或阈值格式无效' };
  return { ok: true, value: { interval, period, threshold } };
}

function parseTrendEmaFilter(raw: unknown): { ok: true; value: TrendEmaFilterConfig | null } | { ok: false; error: string } {
  if (raw === null || raw === undefined) return { ok: true, value: null };
  if (!isRecord(raw)) return { ok: false, error: 'trend_ema_filter 格式错误' };
  const interval = typeof raw.interval === 'string' ? raw.interval.trim() : '';
  const period = asInt(raw.period);
  if (!ALLOWED_FILTER_INTERVALS.has(interval)) return { ok: false, error: '不支持的趋势 EMA K 线周期' };
  if (period === null) return { ok: false, error: '趋势 EMA 周期必须为整数' };
  return { ok: true, value: { interval, period } };
}

function parseMartingalePreset(raw: unknown, symbol?: string): { ok: true; prefill: BacktestRoutePrefill; summary: string } | { ok: false; error: string } {
  if (!isRecord(raw)) return { ok: false, error: '缺少有效的 martingale_config 马丁参数对象' };
  const baseDefault = defaultMartingaleConfig('LONG');
  const direction = raw.direction === 'SHORT' ? 'SHORT' : raw.direction === 'LONG' || raw.direction === undefined ? 'LONG' : null;
  if (!direction) return { ok: false, error: '马丁格尔方向必须为 LONG 或 SHORT' };

  const baseOrder = asUnsignedDecimal(raw.base_order_usdc);
  const safetyOrder = asUnsignedDecimal(raw.safety_order_usdc);
  const maxSafety = asInt(raw.max_safety_orders);
  const priceDev = asUnsignedDecimal(raw.price_deviation_pct);
  const stepScale = asUnsignedDecimal(raw.step_scale);
  const volumeScale = asUnsignedDecimal(raw.volume_scale);
  const activeWindow = asInt(raw.active_safety_window);
  const takeProfit = asUnsignedDecimal(raw.take_profit_pct);
  if (!baseOrder || !safetyOrder || maxSafety === null || !priceDev || !stepScale || !volumeScale || activeWindow === null || !takeProfit) {
    return { ok: false, error: '马丁格尔核心阶梯参数缺失或格式无效' };
  }

  const trailingTp = asOptionalUnsignedDecimal(raw.trailing_tp_callback_pct);
  const stopLoss = asOptionalUnsignedDecimal(raw.stop_loss_pct);
  const maxPos = asOptionalUnsignedDecimal(raw.max_position_usdc);
  const minLiq = asOptionalUnsignedDecimal(raw.min_liquidation_distance_pct);
  if (!trailingTp.ok || !stopLoss.ok || !maxPos.ok || !minLiq.ok) {
    return { ok: false, error: '马丁格尔止盈/止损/仓位上限字段格式无效' };
  }

  const rsiRes = parseRsiFilter(raw.entry_rsi);
  if (!rsiRes.ok) return rsiRes;
  const emaRes = parseTrendEmaFilter(raw.trend_ema_filter);
  if (!emaRes.ok) return emaRes;

  const cooldownBars = raw.stop_loss_cooldown_bars === undefined ? 0 : asInt(raw.stop_loss_cooldown_bars);
  if (cooldownBars === null) return { ok: false, error: '止损冷却 K 线根数必须为整数' };

  const baseOrderType: MartingaleBaseOrderType = raw.base_order_type === 'LIMIT' ? 'LIMIT' : 'MARKET';
  if (raw.base_order_type !== undefined && raw.base_order_type !== 'MARKET' && raw.base_order_type !== 'LIMIT') {
    return { ok: false, error: '首单类型必须为 MARKET 或 LIMIT' };
  }

  const config: MartingaleConfig = {
    ...baseDefault,
    direction,
    base_order_usdc: baseOrder,
    safety_order_usdc: safetyOrder,
    max_safety_orders: maxSafety,
    price_deviation_pct: priceDev,
    step_scale: stepScale,
    volume_scale: volumeScale,
    active_safety_window: activeWindow,
    take_profit_pct: takeProfit,
    trailing_tp_callback_pct: trailingTp.value,
    stop_loss_pct: stopLoss.value,
    stop_after_stop_loss: typeof raw.stop_after_stop_loss === 'boolean' ? raw.stop_after_stop_loss : true,
    auto_restart: typeof raw.auto_restart === 'boolean' ? raw.auto_restart : true,
    entry_rsi: rsiRes.value,
    trend_ema_filter: emaRes.value,
    stop_loss_cooldown_bars: cooldownBars,
    base_order_type: baseOrderType,
    post_only_safety: typeof raw.post_only_safety === 'boolean' ? raw.post_only_safety : true,
    max_position_usdc: maxPos.value,
    min_liquidation_distance_pct: minLiq.value,
  };

  const errors = validateMartingaleConfigClient(config);
  if (errors.length > 0) {
    return { ok: false, error: errors[0] };
  }

  const label = `${symbol ? `${symbol} · ` : ''}马丁格尔（${directionLabel(direction)}）`;
  return { ok: true, prefill: buildBacktestPrefillFromMartingale(symbol, config), summary: label };
}

function parseTrendTemplate(raw: unknown): { ok: true; value: TrendTemplateConfig } | { ok: false; error: string } {
  if (!isRecord(raw) || typeof raw.template !== 'string') {
    return { ok: false, error: 'CTA 趋势模板配置缺失或格式错误' };
  }
  if (raw.template === 'donchian') {
    const entryPeriod = asInt(raw.entry_period);
    const exitPeriod = asInt(raw.exit_period);
    const filterEma = raw.filter_ema_period === null || raw.filter_ema_period === undefined || raw.filter_ema_period === ''
      ? null
      : asInt(raw.filter_ema_period);
    if (entryPeriod === null || exitPeriod === null || (raw.filter_ema_period !== null && raw.filter_ema_period !== undefined && raw.filter_ema_period !== '' && filterEma === null)) {
      return { ok: false, error: '唐奇安通道周期必须为整数' };
    }
    return { ok: true, value: { template: 'donchian', entry_period: entryPeriod, exit_period: exitPeriod, filter_ema_period: filterEma } };
  }
  if (raw.template === 'dual_ema') {
    const fast = asInt(raw.fast_period);
    const slow = asInt(raw.slow_period);
    const minSpread = asUnsignedDecimal(raw.min_spread_pct);
    const cooldown = asInt(raw.cooldown_bars);
    if (fast === null || slow === null || !minSpread || cooldown === null) {
      return { ok: false, error: '双 EMA 模板参数格式无效' };
    }
    return { ok: true, value: { template: 'dual_ema', fast_period: fast, slow_period: slow, min_spread_pct: minSpread, cooldown_bars: cooldown } };
  }
  if (raw.template === 'supertrend') {
    const atrPeriod = asInt(raw.atr_period);
    const multiplier = asUnsignedDecimal(raw.multiplier);
    const stopMode: SupertrendStopMode | null = raw.stop_mode === 'supertrend_band' || raw.stop_mode === 'fixed_atr_mult' || raw.stop_mode === 'tighter_of_both'
      ? raw.stop_mode
      : null;
    if (atrPeriod === null || !multiplier || !stopMode) {
      return { ok: false, error: 'Supertrend 模板参数格式无效' };
    }
    return { ok: true, value: { template: 'supertrend', atr_period: atrPeriod, multiplier, stop_mode: stopMode } };
  }
  return { ok: false, error: `不支持的趋势模板：${raw.template}` };
}

function parseTrendSizing(raw: unknown): { ok: true; value: TrendSizingMode } | { ok: false; error: string } {
  if (!isRecord(raw) || typeof raw.mode !== 'string') {
    return { ok: false, error: 'CTA 仓位模式配置缺失或格式错误' };
  }
  if (raw.mode === 'fixed_notional') {
    const orderUsdc = asUnsignedDecimal(raw.order_usdc);
    if (!orderUsdc) return { ok: false, error: '固定名义下单金额格式无效' };
    return { ok: true, value: { mode: 'fixed_notional', order_usdc: orderUsdc } };
  }
  if (raw.mode === 'fixed_risk_atr') {
    const riskUsdc = asUnsignedDecimal(raw.risk_usdc);
    const atrPeriod = asInt(raw.atr_period);
    const stopAtrMult = asUnsignedDecimal(raw.stop_atr_mult);
    const maxPos = asUnsignedDecimal(raw.max_position_usdc);
    if (!riskUsdc || atrPeriod === null || !stopAtrMult || !maxPos) {
      return { ok: false, error: 'ATR 等风险定仓参数格式无效' };
    }
    return {
      ok: true,
      value: {
        mode: 'fixed_risk_atr',
        risk_usdc: riskUsdc,
        atr_period: atrPeriod,
        stop_atr_mult: stopAtrMult,
        max_position_usdc: maxPos,
      },
    };
  }
  return { ok: false, error: `不支持的定仓模式：${raw.mode}` };
}

function parseAdxFilter(raw: unknown): { ok: true; value: AdxFilterConfig | null } | { ok: false; error: string } {
  if (raw === null || raw === undefined) return { ok: true, value: null };
  if (!isRecord(raw)) return { ok: false, error: 'adx_filter 格式错误' };
  const period = asInt(raw.period);
  const minAdx = asUnsignedDecimal(raw.min_adx);
  if (period === null || !minAdx) return { ok: false, error: 'ADX 周期或强度阈值格式无效' };
  return { ok: true, value: { period, min_adx: minAdx } };
}

function parseTrendPreset(raw: unknown, symbol?: string): { ok: true; prefill: BacktestRoutePrefill; summary: string } | { ok: false; error: string } {
  if (!isRecord(raw)) return { ok: false, error: '缺少有效的 trend_config CTA 趋势参数对象' };
  const baseDefault = defaultTrendConfig('BOTH');
  const direction: TrendDirectionMode | null = raw.direction === 'LONG' || raw.direction === 'SHORT' || raw.direction === 'BOTH'
    ? raw.direction
    : raw.direction === undefined
      ? 'BOTH'
      : null;
  if (!direction) return { ok: false, error: 'CTA 趋势方向必须为 LONG、SHORT 或 BOTH' };

  const klineInterval = typeof raw.kline_interval === 'string' ? raw.kline_interval.trim() : baseDefault.kline_interval;
  const tplRes = parseTrendTemplate(raw.template);
  if (!tplRes.ok) return tplRes;
  const sizingRes = parseTrendSizing(raw.sizing);
  if (!sizingRes.ok) return sizingRes;
  const adxRes = parseAdxFilter(raw.adx_filter);
  if (!adxRes.ok) return adxRes;

  const atrPeriod = raw.atr_period === undefined ? baseDefault.atr_period : asInt(raw.atr_period);
  const debounce = raw.sl_update_debounce_pct === undefined ? baseDefault.sl_update_debounce_pct : asUnsignedDecimal(raw.sl_update_debounce_pct);
  const stopMult = asOptionalUnsignedDecimal(raw.stop_atr_mult);
  const trailAct = asOptionalUnsignedDecimal(raw.trailing_activation_pct);
  const trailCb = asOptionalUnsignedDecimal(raw.trailing_callback_pct);
  const trailAtr = asOptionalUnsignedDecimal(raw.trailing_atr_mult);
  const maxPos = asOptionalUnsignedDecimal(raw.max_position_usdc);
  const minLiq = asOptionalUnsignedDecimal(raw.min_liquidation_distance_pct);
  if (atrPeriod === null || !debounce || !stopMult.ok || !trailAct.ok || !trailCb.ok || !trailAtr.ok || !maxPos.ok || !minLiq.ok) {
    return { ok: false, error: 'CTA 趋势止损或风控字段格式无效' };
  }

  const config: TrendConfig = {
    direction,
    kline_interval: klineInterval,
    template: tplRes.value,
    sizing: sizingRes.value,
    atr_period: atrPeriod,
    stop_atr_mult: stopMult.value,
    trailing_activation_pct: trailAct.value,
    trailing_callback_pct: trailCb.value,
    trailing_atr_mult: trailAtr.value,
    sl_update_debounce_pct: debounce,
    max_position_usdc: maxPos.value,
    min_liquidation_distance_pct: minLiq.value,
    adx_filter: adxRes.value,
  };

  const errors = validateTrendConfig(config);
  if (errors.length > 0) {
    return { ok: false, error: errors[0] };
  }

  const label = `${symbol ? `${symbol} · ` : ''}${trendTemplateLabel(config.template.template)}（${directionLabel(direction)}）`;
  return { ok: true, prefill: buildBacktestPrefillFromTrend(symbol, config), summary: label };
}

export function parseBacktestStrategyPreset(rawText: string): ParseResult {
  const trimmed = rawText.trim();
  if (!trimmed) {
    return { ok: false, error: '请输入或选择策略配置 JSON' };
  }

  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(trimmed);
  } catch {
    return { ok: false, error: 'JSON 语法解析失败，请检查引号、逗号或括号是否完整' };
  }

  if (!isRecord(parsedJson)) {
    return { ok: false, error: '策略配置根节点必须是 JSON 对象' };
  }

  if (parsedJson.schema_version !== undefined && parsedJson.schema_version !== BACKTEST_PRESET_SCHEMA_VERSION) {
    return { ok: false, error: `不支持的配置版本 schema_version: ${String(parsedJson.schema_version)}` };
  }

  let symbol: string | undefined;
  if (parsedJson.symbol !== undefined && parsedJson.symbol !== null && String(parsedJson.symbol).trim() !== '') {
    if (typeof parsedJson.symbol !== 'string' || !SYMBOL_PATTERN.test(parsedJson.symbol.trim())) {
      return { ok: false, error: '交易对 symbol 格式无效' };
    }
    symbol = parsedJson.symbol.trim().toUpperCase();
  }

  const playbackRes = parseBacktestPlayback(parsedJson.backtest);
  if (!playbackRes.ok) {
    return playbackRes;
  }

  const strategyType = inferStrategyType(parsedJson);
  if (!strategyType) {
    return { ok: false, error: '无法识别策略类型，请包含有效的 strategy_type 及对应策略配置' };
  }

  if (strategyType === 'grid') {
    const gridSource = parsedJson.grid_config ?? (parsedJson.grid_interval !== undefined ? parsedJson : undefined);
    const gridRes = parseGridPreset(gridSource, symbol);
    if (!gridRes.ok) return gridRes;
    return {
      ok: true,
      data: {
        strategy_type: 'grid',
        symbol,
        prefill: gridRes.prefill,
        backtest: playbackRes.value,
        summary: gridRes.summary,
      },
    };
  }

  if (strategyType === 'martingale') {
    const mgRes = parseMartingalePreset(parsedJson.martingale_config, symbol);
    if (!mgRes.ok) return mgRes;
    return {
      ok: true,
      data: {
        strategy_type: 'martingale',
        symbol,
        prefill: mgRes.prefill,
        backtest: playbackRes.value,
        summary: mgRes.summary,
      },
    };
  }

  const trendRes = parseTrendPreset(parsedJson.trend_config, symbol);
  if (!trendRes.ok) return trendRes;
  return {
    ok: true,
    data: {
      strategy_type: 'trend',
      symbol,
      prefill: trendRes.prefill,
      backtest: playbackRes.value,
      summary: trendRes.summary,
    },
  };
}
