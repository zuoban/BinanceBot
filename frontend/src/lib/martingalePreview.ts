/** Exact decimal preview for Martingale DCA ladder, average entry, take-profit and stop-loss levels. */
import {
  formatDecimal,
  parseUnsignedDecimal,
  rescaleDecimal,
  scaleDecimalPair,
  type Fixed,
} from './decimal';
import type { MartingaleConfig } from './types';

export interface MartingaleLadderLevel {
  index: number;
  label: string;
  deviationPct: string;
  triggerPrice: string;
  orderUsdc: string;
  quantity: string;
  cumulativeUsdc: string;
  cumulativeQty: string;
  avgPrice: string;
  takeProfitPrice: string;
  requiredRecoveryPct: string;
  estimatedInitialMargin: string | null;
}

export interface MartingalePreviewInput {
  referencePrice: unknown;
  config: MartingaleConfig;
  leverage?: number | null;
  tickSize?: unknown;
  stepSize?: unknown;
}

export interface MartingalePreviewResult {
  levels: MartingaleLadderLevel[];
  totalMaxUsdc: string;
  maxCumulativeDeviationPct: string;
  stopLossPrice: string | null;
  stopLossDeviationPct: string | null;
  estimatedInitialMargin: string | null;
  exceedsMaxPosition: boolean;
  feeWarning: string | null;
  errors: string[];
}

export function defaultMartingaleConfig(direction: 'LONG' | 'SHORT' = 'LONG'): MartingaleConfig {
  return {
    direction,
    base_order_usdc: '100',
    safety_order_usdc: '100',
    max_safety_orders: 5,
    price_deviation_pct: '2.0',
    step_scale: '1.3',
    volume_scale: '1.25',
    active_safety_window: 3,
    take_profit_pct: '1.5',
    trailing_tp_callback_pct: null,
    stop_loss_pct: '22',
    stop_after_stop_loss: true,
    auto_restart: true,
    entry_rsi: null,
    trend_ema_filter: { interval: '1h', period: 50 },
    stop_loss_cooldown_bars: 4,
    base_order_type: 'MARKET',
    post_only_safety: true,
    max_position_usdc: null,
    min_liquidation_distance_pct: null,
  };
}

function mulFixed(a: Fixed, b: Fixed): Fixed {
  return { n: a.n * b.n, s: a.s + b.s };
}

function addFixed(a: Fixed, b: Fixed): Fixed {
  const [la, rb, scale] = scaleDecimalPair(a, b);
  return { n: la + rb, s: scale };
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

function trimFixed(value: Fixed, maxDecimals: number): string {
  if (value.s <= maxDecimals) return formatDecimal(value.n, value.s);
  const factor = 10n ** BigInt(value.s - maxDecimals);
  return formatDecimal((value.n + factor / 2n) / factor, maxDecimals);
}

function cmpFixed(a: Fixed, b: Fixed): number {
  const [la, rb] = scaleDecimalPair(a, b);
  return la < rb ? -1 : la > rb ? 1 : 0;
}

export function validateMartingaleConfigFieldErrors(config: MartingaleConfig): Record<string, string> {
  const fieldErrors: Record<string, string> = {};
  const setErr = (key: string, msg: string) => {
    if (!fieldErrors[key]) fieldErrors[key] = msg;
  };
  const base = parseUnsignedDecimal(config.base_order_usdc);
  const safety = parseUnsignedDecimal(config.safety_order_usdc);
  const dev = parseUnsignedDecimal(config.price_deviation_pct);
  const stepScale = parseUnsignedDecimal(config.step_scale);
  const volScale = parseUnsignedDecimal(config.volume_scale);
  const tp = parseUnsignedDecimal(config.take_profit_pct);

  if (!base || base.n === 0n) setErr('base_order_usdc', '首单金额必须大于 0');
  if (!safety || safety.n === 0n) setErr('safety_order_usdc', '安全单金额必须大于 0');
  if (!Number.isInteger(config.max_safety_orders) || config.max_safety_orders < 1 || config.max_safety_orders > 15) {
    setErr('max_safety_orders', '最大安全单数必须在 1–15 之间');
  }
  if (!Number.isInteger(config.active_safety_window) || config.active_safety_window < 1 || config.active_safety_window > config.max_safety_orders) {
    setErr('active_safety_window', '前置安全单窗口必须在 1 与最大安全单数之间');
  }
  if (!dev || dev.n === 0n || cmpFixed(dev, { n: 50n, s: 0 }) > 0) {
    setErr('price_deviation_pct', '初始下跌/反弹间距须在 (0, 50]% 之间');
  }
  if (!stepScale || cmpFixed(stepScale, { n: 1n, s: 0 }) < 0 || cmpFixed(stepScale, { n: 5n, s: 0 }) > 0) {
    setErr('step_scale', '间距倍数须在 [1.0, 5.0] 之间');
  }
  if (!volScale || cmpFixed(volScale, { n: 1n, s: 0 }) < 0 || cmpFixed(volScale, { n: 5n, s: 0 }) > 0) {
    setErr('volume_scale', '金额倍数须在 [1.0, 5.0] 之间');
  }
  if (!tp || tp.n === 0n || cmpFixed(tp, { n: 100n, s: 0 }) > 0) {
    setErr('take_profit_pct', '止盈比例须在 (0, 100]% 之间');
  }

  let cumulativeDev: Fixed = { n: 0n, s: 0 };
  if (dev && stepScale && Number.isInteger(config.max_safety_orders) && config.max_safety_orders >= 1 && config.max_safety_orders <= 15) {
    let step = dev;
    for (let i = 0; i < config.max_safety_orders; i++) {
      if (i > 0) step = mulFixed(step, stepScale);
      cumulativeDev = addFixed(cumulativeDev, step);
    }
    if (config.direction === 'LONG' && cmpFixed(cumulativeDev, { n: 95n, s: 0 }) >= 0) {
      const msg = `做多累计安全单跌幅 (${trimFixed(cumulativeDev, 2)}%) 必须严格小于 95%`;
      setErr('price_deviation_pct', msg);
      setErr('step_scale', msg);
      setErr('max_safety_orders', msg);
    }
  }

  if (config.trailing_tp_callback_pct != null && String(config.trailing_tp_callback_pct).trim() !== '') {
    const callback = parseUnsignedDecimal(config.trailing_tp_callback_pct);
    if (!callback || callback.n === 0n) {
      setErr('trailing_tp_callback_pct', '追踪止盈回调幅度必须大于 0');
    } else if (tp && cmpFixed(callback, tp) >= 0) {
      setErr('trailing_tp_callback_pct', '追踪止盈回调幅度必须严格小于止盈比例');
    }
  }

  if (config.stop_loss_pct != null && String(config.stop_loss_pct).trim() !== '') {
    const sl = parseUnsignedDecimal(config.stop_loss_pct);
    if (!sl || sl.n === 0n) {
      setErr('stop_loss_pct', '硬止损比例必须大于 0');
    } else if (cmpFixed(sl, cumulativeDev) <= 0) {
      setErr('stop_loss_pct', `硬止损比例 (${trimFixed(sl, 2)}%) 必须严格大于最大安全单累计偏离 (${trimFixed(cumulativeDev, 2)}%)`);
    } else if (config.direction === 'LONG' && cmpFixed(sl, { n: 99n, s: 0 }) >= 0) {
      setErr('stop_loss_pct', '做多硬止损比例必须小于 99%');
    }
  }

  if (config.entry_rsi) {
    if (!Number.isInteger(config.entry_rsi.period) || config.entry_rsi.period < 2 || config.entry_rsi.period > 100) {
      setErr('entry_rsi_period', 'RSI 周期须在 2–100 之间');
    }
    const th = parseUnsignedDecimal(config.entry_rsi.threshold);
    if (!th || cmpFixed(th, { n: 1n, s: 0 }) < 0 || cmpFixed(th, { n: 99n, s: 0 }) > 0) {
      setErr('entry_rsi_threshold', 'RSI 阈值须在 [1, 99] 之间');
    }
  }

  if (config.trend_ema_filter) {
    const allowedIntervals = new Set(['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d']);
    if (!allowedIntervals.has(config.trend_ema_filter.interval)) {
      setErr('trend_ema_interval', '不支持的趋势 EMA K 线周期');
    }
    if (!Number.isInteger(config.trend_ema_filter.period) || config.trend_ema_filter.period < 5 || config.trend_ema_filter.period > 500) {
      setErr('trend_ema_period', '趋势 EMA 周期须在 5–500 之间');
    }
  }

  const cooldownBars = config.stop_loss_cooldown_bars ?? 0;
  if (!Number.isInteger(cooldownBars) || cooldownBars < 0 || cooldownBars > 200) {
    setErr('stop_loss_cooldown_bars', '止损冷却 K 线根数必须在 0–200 之间');
  }

  return fieldErrors;
}

export function validateMartingaleConfigClient(config: MartingaleConfig): string[] {
  return [...new Set(Object.values(validateMartingaleConfigFieldErrors(config)))];
}

export function buildMartingalePreview(input: MartingalePreviewInput): MartingalePreviewResult | null {
  const refPrice = parseUnsignedDecimal(input.referencePrice);
  const errors = validateMartingaleConfigClient(input.config);
  const tp = parseUnsignedDecimal(input.config.take_profit_pct);
  const feeWarning = tp && cmpFixed(tp, { n: 15n, s: 2 }) <= 0
    ? '当前止盈目标 ≤ 0.15%，扣除双边手续费（约 0.07%–0.10%）与滑点后净盈利空间较薄'
    : null;

  if (!refPrice || refPrice.n === 0n || errors.length > 0) {
    return errors.length > 0
      ? {
        levels: [],
        totalMaxUsdc: '0',
        maxCumulativeDeviationPct: '0',
        stopLossPrice: null,
        stopLossDeviationPct: null,
        estimatedInitialMargin: null,
        exceedsMaxPosition: false,
        feeWarning,
        errors,
      }
      : null;
  }

  const baseUsdc = parseUnsignedDecimal(input.config.base_order_usdc)!;
  const safetyUsdc = parseUnsignedDecimal(input.config.safety_order_usdc)!;
  const devPct = parseUnsignedDecimal(input.config.price_deviation_pct)!;
  const stepScale = parseUnsignedDecimal(input.config.step_scale)!;
  const volScale = parseUnsignedDecimal(input.config.volume_scale)!;
  const tpPct = tp!;
  const tickStep = parseUnsignedDecimal(input.tickSize);
  const qtyStep = parseUnsignedDecimal(input.stepSize);
  const priceScale = tickStep ? tickStep.s : Math.max(refPrice.s, 4);
  const qtyScale = qtyStep ? qtyStep.s : 6;
  const leverageFixed = input.leverage && input.leverage > 0
    ? { n: BigInt(Math.round(input.leverage)), s: 0 }
    : null;

  const isLong = input.config.direction === 'LONG';
  const hundred: Fixed = { n: 100n, s: 0 };
  const one: Fixed = { n: 1n, s: 0 };

  const calcTpPrice = (avg: Fixed): Fixed => {
    const rate = divFixed(tpPct, hundred, 8);
    const mult = isLong ? addFixed(one, rate) : { n: rescaleDecimal(one, 8) - rescaleDecimal(rate, 8), s: 8 };
    return roundToPrecision(mulFixed(avg, mult), tickStep, 'round', priceScale);
  };

  const calcTriggerPrice = (cumulativePct: Fixed): Fixed => {
    const rate = divFixed(cumulativePct, hundred, 8);
    const multScale = 8;
    const oneScaled = rescaleDecimal(one, multScale);
    const rateScaled = rescaleDecimal(rate, multScale);
    const mult: Fixed = {
      n: isLong ? oneScaled - rateScaled : oneScaled + rateScaled,
      s: multScale,
    };
    return roundToPrecision(mulFixed(refPrice, mult), tickStep, 'round', priceScale);
  };

  const calcRecoveryPct = (price: Fixed, tpPrice: Fixed): string => {
    if (price.n === 0n) return '0';
    const [p, t, s] = scaleDecimalPair(price, tpPrice);
    const diff = isLong ? (t > p ? t - p : 0n) : (p > t ? p - t : 0n);
    return trimFixed(divFixed({ n: diff * 100n, s }, price, 4), 2);
  };

  const levels: MartingaleLadderLevel[] = [];
  let cumUsdc: Fixed = { n: 0n, s: 0 };
  let cumQty: Fixed = { n: 0n, s: 0 };

  const pushLevel = (index: number, label: string, deviationPct: Fixed, triggerPrice: Fixed, targetUsdc: Fixed) => {
    const qty = roundToPrecision(divFixed(targetUsdc, triggerPrice, qtyScale + 2), qtyStep, 'floor', qtyScale);
    const actualUsdc = mulFixed(triggerPrice, qty.n > 0n ? qty : divFixed(targetUsdc, triggerPrice, qtyScale));
    cumUsdc = addFixed(cumUsdc, actualUsdc);
    cumQty = addFixed(cumQty, qty.n > 0n ? qty : divFixed(targetUsdc, triggerPrice, qtyScale));
    const avg = divFixed(cumUsdc, cumQty, priceScale + 2);
    const roundedAvg = roundToPrecision(avg, null, 'round', priceScale);
    const tpPrice = calcTpPrice(roundedAvg);
    const margin = leverageFixed ? trimFixed(divFixed(cumUsdc, leverageFixed, 4), 2) : null;

    levels.push({
      index,
      label,
      deviationPct: trimFixed(deviationPct, 2),
      triggerPrice: trimFixed(triggerPrice, priceScale),
      orderUsdc: trimFixed(actualUsdc, 2),
      quantity: trimFixed(qty.n > 0n ? qty : divFixed(targetUsdc, triggerPrice, qtyScale), qtyScale),
      cumulativeUsdc: trimFixed(cumUsdc, 2),
      cumulativeQty: trimFixed(cumQty, qtyScale),
      avgPrice: trimFixed(roundedAvg, priceScale),
      takeProfitPrice: trimFixed(tpPrice, priceScale),
      requiredRecoveryPct: calcRecoveryPct(triggerPrice, tpPrice),
      estimatedInitialMargin: margin,
    });
  };

  pushLevel(0, '首单', { n: 0n, s: 0 }, roundToPrecision(refPrice, tickStep, 'round', priceScale), baseUsdc);

  let stepPct = devPct;
  let cumDevPct: Fixed = { n: 0n, s: 0 };
  let orderUsdc = safetyUsdc;

  for (let idx = 1; idx <= input.config.max_safety_orders; idx++) {
    if (idx > 1) {
      stepPct = mulFixed(stepPct, stepScale);
      orderUsdc = mulFixed(orderUsdc, volScale);
    }
    cumDevPct = addFixed(cumDevPct, stepPct);
    const triggerPrice = calcTriggerPrice(cumDevPct);
    pushLevel(idx, `安全单 #${idx}`, cumDevPct, triggerPrice, orderUsdc);
  }

  let stopLossPrice: string | null = null;
  let stopLossDeviationPct: string | null = null;
  if (input.config.stop_loss_pct != null && String(input.config.stop_loss_pct).trim() !== '') {
    const slPct = parseUnsignedDecimal(input.config.stop_loss_pct);
    if (slPct) {
      stopLossDeviationPct = trimFixed(slPct, 2);
      stopLossPrice = trimFixed(calcTriggerPrice(slPct), priceScale);
    }
  }

  const maxPos = parseUnsignedDecimal(input.config.max_position_usdc);
  const exceedsMaxPosition = !!maxPos && cmpFixed(cumUsdc, maxPos) > 0;
  const totalMargin = leverageFixed ? trimFixed(divFixed(cumUsdc, leverageFixed, 4), 2) : null;

  return {
    levels,
    totalMaxUsdc: trimFixed(cumUsdc, 2),
    maxCumulativeDeviationPct: trimFixed(cumDevPct, 2),
    stopLossPrice,
    stopLossDeviationPct,
    estimatedInitialMargin: totalMargin,
    exceedsMaxPosition,
    feeWarning,
    errors: [],
  };
}
