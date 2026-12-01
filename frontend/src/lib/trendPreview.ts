/** Exact decimal preview for CTA Trend single-trade sizing, ATR stop loss, and initial margin estimate. */
import {
  formatDecimal,
  parseUnsignedDecimal,
  rescaleDecimal,
  scaleDecimalPair,
  type Fixed,
} from './decimal';
import type { TrendConfig, TrendDirectionMode } from './types';

export interface TrendPreviewInput {
  referencePrice: unknown;
  sampleAtr?: unknown;
  config: TrendConfig;
  leverage?: number | null;
  tickSize?: unknown;
  stepSize?: unknown;
}

export interface TrendPreviewResult {
  notionalUsdc: string;
  quantity: string;
  atrValue: string;
  atrEstimated: boolean;
  stopDistance: string | null;
  stopDistancePct: string | null;
  longStopPrice: string | null;
  shortStopPrice: string | null;
  maxLossUsdc: string | null;
  estimatedInitialMargin: string | null;
  trailingSummary: string;
  errors: string[];
}

export function defaultTrendConfig(direction: TrendDirectionMode = 'BOTH'): TrendConfig {
  return {
    direction,
    kline_interval: '1h',
    template: {
      template: 'donchian',
      entry_period: 20,
      exit_period: 10,
      filter_ema_period: 100,
    },
    sizing: {
      mode: 'fixed_notional',
      order_usdc: '200',
    },
    atr_period: 14,
    stop_atr_mult: '2.5',
    trailing_activation_pct: '1.0',
    trailing_callback_pct: '1.5',
    trailing_atr_mult: null,
    sl_update_debounce_pct: '0.2',
    max_position_usdc: '2000',
    min_liquidation_distance_pct: null,
    adx_filter: { period: 14, min_adx: '20' },
  };
}

function mulFixed(a: Fixed, b: Fixed): Fixed {
  return { n: a.n * b.n, s: a.s + b.s };
}

function addFixed(a: Fixed, b: Fixed): Fixed {
  const [la, rb, scale] = scaleDecimalPair(a, b);
  return { n: la + rb, s: scale };
}

function subFixed(a: Fixed, b: Fixed): Fixed {
  const [la, rb, scale] = scaleDecimalPair(a, b);
  return { n: la - rb, s: scale };
}

function divFixed(a: Fixed, b: Fixed, resultScale: number): Fixed {
  if (b.n === 0n) return { n: 0n, s: resultScale };
  const shift = resultScale + b.s - a.s;
  if (shift >= 0) {
    const num = a.n * 10n ** BigInt(shift);
    return { n: (num + b.n / 2n) / b.n, s: resultScale };
  }
  const den = b.n * 10n ** BigInt(-shift);
  return { n: (a.n + den / 2n) / den, s: resultScale };
}

function cmpFixed(a: Fixed, b: Fixed): number {
  const [la, rb] = scaleDecimalPair(a, b);
  return la < rb ? -1 : la > rb ? 1 : 0;
}

function rescaleFixed(value: Fixed, targetScale: number): Fixed {
  if (targetScale >= value.s) {
    return { n: rescaleDecimal(value, targetScale), s: targetScale };
  }
  const factor = 10n ** BigInt(value.s - targetScale);
  const half = factor / 2n;
  const rounded = value.n >= 0n ? (value.n + half) / factor : (value.n - half) / factor;
  return { n: rounded, s: targetScale };
}

function roundToPrecision(value: Fixed, step: Fixed | null, mode: 'floor' | 'round', fallbackScale: number): Fixed {
  if (!step || step.n === 0n) {
    if (value.s <= fallbackScale) return value;
    const factor = 10n ** BigInt(value.s - fallbackScale);
    return { n: (value.n + factor / 2n) / factor, s: fallbackScale };
  }
  const [valScaled, stepScaled, scale] = scaleDecimalPair(value, step);
  const units = mode === 'floor'
    ? valScaled / stepScaled
    : (valScaled + stepScaled / 2n) / stepScaled;
  return { n: units * stepScaled, s: scale };
}

export function validateTrendConfigFieldErrors(config: TrendConfig): Record<string, string> {
  const fieldErrors: Record<string, string> = {};
  const setErr = (key: string, msg: string) => {
    if (!fieldErrors[key]) fieldErrors[key] = msg;
  };
  const allowedIntervals = new Set(['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d']);
  if (!allowedIntervals.has(config.kline_interval)) {
    setErr('kline_interval', '不支持的信号 K 线周期');
  }
  if (!Number.isInteger(config.atr_period) || config.atr_period < 2 || config.atr_period > 100) {
    setErr('atr_period', 'ATR 周期必须在 2 到 100 之间');
  }
  if (config.template.template === 'donchian') {
    if (!Number.isInteger(config.template.entry_period) || config.template.entry_period < 2 || config.template.entry_period > 500) {
      setErr('template.entry_period', '唐奇安入场周期必须在 2 到 500 之间');
    }
    if (!Number.isInteger(config.template.exit_period) || config.template.exit_period < 1 || config.template.exit_period > config.template.entry_period) {
      setErr('template.exit_period', '唐奇安离场周期必须在 1 与入场周期之间');
    }
    if (config.template.filter_ema_period !== null && (config.template.filter_ema_period < 5 || config.template.filter_ema_period > 500)) {
      setErr('template.filter_ema_period', '趋势过滤 EMA 周期必须在 5 到 500 之间');
    }
  } else if (config.template.template === 'dual_ema') {
    if (config.template.fast_period < 2 || config.template.fast_period > 100) {
      setErr('template.fast_period', '快线 EMA 周期必须在 2 到 100 之间');
    }
    if (config.template.slow_period <= config.template.fast_period || config.template.slow_period > 500) {
      setErr('template.slow_period', '慢线 EMA 周期必须大于快线且不超过 500');
    }
    const spread = parseUnsignedDecimal(config.template.min_spread_pct);
    if (!spread || cmpFixed(spread, { n: 10n, s: 0 }) > 0) {
      setErr('template.min_spread_pct', '最小均线差值比例必须在 0% 到 10% 之间');
    }
    if (!Number.isInteger(config.template.cooldown_bars) || config.template.cooldown_bars < 0 || config.template.cooldown_bars > 20) {
      setErr('template.cooldown_bars', '冷却柱数必须在 0 到 20 之间');
    }
  } else {
    if (config.template.atr_period < 2 || config.template.atr_period > 100) {
      setErr('template.atr_period', 'Supertrend ATR 周期必须在 2 到 100 之间');
    }
    const mult = parseUnsignedDecimal(config.template.multiplier);
    if (!mult || cmpFixed(mult, { n: 5n, s: 1 }) < 0 || cmpFixed(mult, { n: 10n, s: 0 }) > 0) {
      setErr('template.multiplier', 'Supertrend 乘数必须在 0.5 到 10 之间');
    }
  }

  if (config.sizing.mode === 'fixed_notional') {
    const order = parseUnsignedDecimal(config.sizing.order_usdc);
    if (!order || order.n <= 0n) {
      setErr('sizing.order_usdc', '单笔开仓名义价值必须大于 0');
    }
  } else {
    const risk = parseUnsignedDecimal(config.sizing.risk_usdc);
    const mult = parseUnsignedDecimal(config.sizing.stop_atr_mult);
    const cap = parseUnsignedDecimal(config.sizing.max_position_usdc);
    if (!risk || risk.n <= 0n) {
      setErr('sizing.risk_usdc', '单笔风险金额必须大于 0');
    }
    if (config.sizing.atr_period < 2 || config.sizing.atr_period > 100) {
      setErr('sizing.atr_period', '风险定仓 ATR 周期必须在 2 到 100 之间');
    }
    if (!mult || cmpFixed(mult, { n: 5n, s: 1 }) < 0 || cmpFixed(mult, { n: 10n, s: 0 }) > 0) {
      setErr('sizing.stop_atr_mult', '风险定仓止损倍数必须在 0.5 到 10 ATR 之间');
    }
    if (!cap || cap.n <= 0n) {
      setErr('sizing.max_position_usdc', '风险定仓上限必须大于 0');
    }
  }

  if (config.stop_atr_mult != null && String(config.stop_atr_mult).trim() !== '') {
    const stopMult = parseUnsignedDecimal(config.stop_atr_mult);
    if (!stopMult || cmpFixed(stopMult, { n: 5n, s: 1 }) < 0 || cmpFixed(stopMult, { n: 15n, s: 0 }) > 0) {
      setErr('stop_atr_mult', '初始止损 ATR 倍数必须在 0.5 到 15 之间');
    }
  }
  if (config.trailing_activation_pct != null && String(config.trailing_activation_pct).trim() !== '') {
    const act = parseUnsignedDecimal(config.trailing_activation_pct);
    if (!act || cmpFixed(act, { n: 100n, s: 0 }) > 0) {
      setErr('trailing_activation_pct', '移动止损激活门槛必须在 0% 到 100% 之间');
    }
  }
  if (config.trailing_callback_pct != null && String(config.trailing_callback_pct).trim() !== '') {
    const cb = parseUnsignedDecimal(config.trailing_callback_pct);
    if (!cb || cb.n <= 0n || cmpFixed(cb, { n: 50n, s: 0 }) > 0) {
      setErr('trailing_callback_pct', '移动止损回撤比例必须在 (0%, 50%] 之间');
    }
  }
  if (config.trailing_atr_mult != null && String(config.trailing_atr_mult).trim() !== '') {
    const trAtr = parseUnsignedDecimal(config.trailing_atr_mult);
    if (!trAtr || cmpFixed(trAtr, { n: 5n, s: 1 }) < 0 || cmpFixed(trAtr, { n: 15n, s: 0 }) > 0) {
      setErr('trailing_atr_mult', 'ATR 吊灯移动止损倍数必须在 0.5 到 15 之间');
    }
  }

  const debounce = parseUnsignedDecimal(config.sl_update_debounce_pct);
  if (!debounce || debounce.n <= 0n || cmpFixed(debounce, { n: 10n, s: 0 }) > 0) {
    setErr('sl_update_debounce_pct', '止损改单防抖阈值必须在 (0%, 10%] 之间');
  }

  if (config.adx_filter) {
    if (!Number.isInteger(config.adx_filter.period) || config.adx_filter.period < 2 || config.adx_filter.period > 100) {
      setErr('adx_period', 'ADX 周期必须在 2 到 100 之间');
    }
    const minAdx = parseUnsignedDecimal(config.adx_filter.min_adx);
    if (!minAdx || cmpFixed(minAdx, { n: 100n, s: 0 }) > 0) {
      setErr('adx_min_adx', 'ADX 最小趋势强度阈值必须在 0 到 100 之间');
    }
  }
  return fieldErrors;
}

export function validateTrendConfig(config: TrendConfig): string[] {
  return [...new Set(Object.values(validateTrendConfigFieldErrors(config)))];
}

export function buildTrendPreview(input: TrendPreviewInput): TrendPreviewResult {
  const errors = validateTrendConfig(input.config);
  const trailingParts: string[] = [];
  if (input.config.trailing_callback_pct) {
    trailingParts.push(`回调 ${input.config.trailing_callback_pct}%`);
  }
  if (input.config.trailing_atr_mult) {
    trailingParts.push(`吊灯 ${input.config.trailing_atr_mult} × ATR`);
  }
  const trailingSummary = trailingParts.length > 0
    ? `${trailingParts.join(' / ')}${input.config.trailing_activation_pct ? `（盈利 ≥ ${input.config.trailing_activation_pct}% 后激活）` : '（开仓即激活）'}`
    : '未启用移动止损';

  const ref = parseUnsignedDecimal(input.referencePrice);
  if (!ref || ref.n <= 0n) {
    return {
      notionalUsdc: '--',
      quantity: '--',
      atrValue: '--',
      atrEstimated: true,
      stopDistance: null,
      stopDistancePct: null,
      longStopPrice: null,
      shortStopPrice: null,
      maxLossUsdc: null,
      estimatedInitialMargin: null,
      trailingSummary,
      errors,
    };
  }

  const tick = parseUnsignedDecimal(input.tickSize);
  const step = parseUnsignedDecimal(input.stepSize);
  const parsedAtr = parseUnsignedDecimal(input.sampleAtr);
  const atrEstimated = !parsedAtr || parsedAtr.n <= 0n;
  const atrFixed = atrEstimated
    ? rescaleFixed(mulFixed(ref, { n: 15n, s: 3 }), Math.max(ref.s, 4))
    : parsedAtr;

  let targetNotional: Fixed;
  if (input.config.sizing.mode === 'fixed_notional') {
    targetNotional = parseUnsignedDecimal(input.config.sizing.order_usdc) ?? { n: 0n, s: 2 };
  } else {
    const risk = parseUnsignedDecimal(input.config.sizing.risk_usdc) ?? { n: 0n, s: 2 };
    const mult = parseUnsignedDecimal(input.config.sizing.stop_atr_mult) ?? { n: 25n, s: 1 };
    const maxCap = parseUnsignedDecimal(input.config.sizing.max_position_usdc) ?? { n: 0n, s: 2 };
    const riskDist = mulFixed(atrFixed, mult);
    const rawQty = riskDist.n > 0n ? divFixed(risk, riskDist, 8) : { n: 0n, s: 4 };
    const rawNotional = mulFixed(rawQty, ref);
    targetNotional = maxCap.n > 0n && cmpFixed(rawNotional, maxCap) > 0 ? maxCap : rawNotional;
  }

  const globalCap = parseUnsignedDecimal(input.config.max_position_usdc);
  if (globalCap && globalCap.n > 0n && cmpFixed(targetNotional, globalCap) > 0) {
    targetNotional = globalCap;
  }

  const rawQty = ref.n > 0n && targetNotional.n > 0n ? divFixed(targetNotional, ref, 8) : { n: 0n, s: 4 };
  const qtyFixed = roundToPrecision(rawQty, step, 'floor', 4);
  const actualNotional = rescaleFixed(mulFixed(qtyFixed, ref), 2);

  const slMult = parseUnsignedDecimal(input.config.stop_atr_mult);
  const stopDistRaw = slMult && slMult.n > 0n ? mulFixed(atrFixed, slMult) : null;
  const priceScale = tick ? tick.s : Math.max(ref.s, 4);
  const stopDistFixed = stopDistRaw ? rescaleFixed(stopDistRaw, priceScale) : null;

  let longStopPrice: string | null = null;
  let shortStopPrice: string | null = null;
  let stopDistancePct: string | null = null;
  let maxLossUsdc: string | null = null;

  if (stopDistFixed && stopDistFixed.n > 0n) {
    const rawLong = subFixed(ref, stopDistFixed);
    const longSl = rawLong.n > 0n ? roundToPrecision(rawLong, tick, 'round', priceScale) : null;
    const shortSl = roundToPrecision(addFixed(ref, stopDistFixed), tick, 'round', priceScale);
    if (longSl && longSl.n > 0n) longStopPrice = formatDecimal(longSl.n, longSl.s);
    if (shortSl.n > 0n) shortStopPrice = formatDecimal(shortSl.n, shortSl.s);
    const pct = divFixed(mulFixed(stopDistFixed, { n: 100n, s: 0 }), ref, 2);
    stopDistancePct = formatDecimal(pct.n, pct.s);
    const estLoss = rescaleFixed(mulFixed(qtyFixed, stopDistFixed), 2);
    maxLossUsdc = formatDecimal(estLoss.n, estLoss.s);
  }

  const lev = typeof input.leverage === 'number' && Number.isFinite(input.leverage) && input.leverage > 0
    ? { n: BigInt(Math.round(input.leverage)), s: 0 }
    : null;
  const estimatedInitialMargin = lev
    ? formatDecimal(divFixed(actualNotional, lev, 2).n, 2)
    : null;

  const atrDisplay = rescaleFixed(atrFixed, priceScale);
  return {
    notionalUsdc: formatDecimal(actualNotional.n, actualNotional.s),
    quantity: formatDecimal(qtyFixed.n, qtyFixed.s),
    atrValue: formatDecimal(atrDisplay.n, atrDisplay.s),
    atrEstimated,
    stopDistance: stopDistFixed ? formatDecimal(stopDistFixed.n, stopDistFixed.s) : null,
    stopDistancePct,
    longStopPrice,
    shortStopPrice,
    maxLossUsdc,
    estimatedInitialMargin,
    trailingSummary,
    errors,
  };
}
