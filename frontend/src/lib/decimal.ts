export type Numeric = string | number;

export interface Fixed {
  n: bigint;
  s: number;
}

const UNSIGNED_DECIMAL_PATTERN = /^\d+(\.\d+)?$/;
const SIGNED_DECIMAL_PATTERN = /^([+-])?(\d+)(?:\.(\d+))?$/;

const MAX_DECIMAL_INPUT_LENGTH = 64;
const MAX_DECIMAL_PART_DIGITS = 30;
const DECIMAL_CACHE_LIMIT = 4096;
const unsignedDecimalCache = new Map<string, Fixed | null>();
const signedDecimalCache = new Map<string, Fixed | null>();
const decimalDisplayCache = new Map<string, string | null>();

function setDecimalCache<V>(cache: Map<string, V>, key: string, value: V) {
  if (cache.has(key)) {
    cache.delete(key);
  } else if (cache.size >= DECIMAL_CACHE_LIMIT) {
    const oldest = cache.keys().next().value;
    if (oldest !== undefined) cache.delete(oldest);
  }
  cache.set(key, value);
}

export function parseUnsignedDecimal(value: unknown): Fixed | null {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
    const cached = unsignedDecimalCache.get(value);
    if (cached !== undefined) return cached;
  }
  const text = String(value).trim();
  if (text.length > MAX_DECIMAL_INPUT_LENGTH || !UNSIGNED_DECIMAL_PATTERN.test(text)) {
    if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      setDecimalCache(unsignedDecimalCache, value, null);
    }
    return null;
  }
  const [whole, fraction = ''] = text.split('.');
  if (whole.replace(/^0+/, '').length > MAX_DECIMAL_PART_DIGITS || fraction.length > MAX_DECIMAL_PART_DIGITS) {
    if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      setDecimalCache(unsignedDecimalCache, value, null);
    }
    return null;
  }
  const parsed: Fixed = { n: BigInt(whole + fraction), s: fraction.length };
  if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
    setDecimalCache(unsignedDecimalCache, value, parsed);
  }
  return parsed;
}

export function parseSignedDecimal(value: unknown): Fixed | null {
  if (value === null || value === undefined) return null;
  let text: string;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return null;
    if (value === 0) return { n: 0n, s: 0 };
    const raw = String(value);
    text = /[eE]/.test(raw) && Math.abs(value) < 1 ? value.toFixed(20) : raw;
  } else if (typeof value === 'string') {
    if (value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      const cached = signedDecimalCache.get(value);
      if (cached !== undefined) return cached;
    }
    text = value.trim();
  } else {
    return null;
  }
  if (text.length > MAX_DECIMAL_INPUT_LENGTH) {
    if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      setDecimalCache(signedDecimalCache, value, null);
    }
    return null;
  }
  const match = SIGNED_DECIMAL_PATTERN.exec(text);
  if (!match) {
    if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      setDecimalCache(signedDecimalCache, value, null);
    }
    return null;
  }
  const [, sign, whole, fraction = ''] = match;
  if (whole.replace(/^0+/, '').length > MAX_DECIMAL_PART_DIGITS || fraction.length > MAX_DECIMAL_PART_DIGITS) {
    if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
      setDecimalCache(signedDecimalCache, value, null);
    }
    return null;
  }
  const magnitude = BigInt(whole + fraction);
  const parsed: Fixed = { n: sign === '-' && magnitude !== 0n ? -magnitude : magnitude, s: fraction.length };
  if (typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH) {
    setDecimalCache(signedDecimalCache, value, parsed);
  }
  return parsed;
}

export const rescaleDecimal = (value: Fixed, scale: number): bigint => value.n * 10n ** BigInt(scale - value.s);

export function scaleDecimalPair(a: Fixed, b: Fixed): [bigint, bigint, number] {
  const scale = Math.max(a.s, b.s);
  return [rescaleDecimal(a, scale), rescaleDecimal(b, scale), scale];
}

export function formatDecimal(n: bigint, scale: number): string {
  if (n === 0n) return '0';
  const negative = n < 0n;
  const abs = negative ? -n : n;
  if (scale === 0) return negative ? `-${abs.toString()}` : abs.toString();
  const digits = abs.toString().padStart(scale + 1, '0');
  const split = digits.length - scale;
  const whole = digits.slice(0, split);
  const fraction = digits.slice(split).replace(/0+$/, '');
  const unsigned = fraction ? `${whole}.${fraction}` : whole;
  return negative ? `-${unsigned}` : unsigned;
}
export function percentToDecimalRate(value: unknown): string | null {
  const parsed = parseSignedDecimal(value);
  if (!parsed) return null;
  if (parsed.n === 0n) return '0';
  return formatDecimal(parsed.n, parsed.s + 2);
}
export function subSignedDecimals(a: unknown, b: unknown): string | null {
  const left = parseSignedDecimal(a), right = parseSignedDecimal(b);
  if (!left || !right) return null;
  const [l, r, scale] = scaleDecimalPair(left, right);
  return formatDecimal(l - r, scale);
}
export function compareSignedDecimals(a: Numeric, b: Numeric): number {
  const left = parseSignedDecimal(a), right = parseSignedDecimal(b);
  if (left && right) {
    const [l, r] = scaleDecimalPair(left, right);
    return l < r ? -1 : l > r ? 1 : 0;
  }
  const na = typeof a === 'string' && a.trim() === '' ? NaN : Number(a);
  const nb = typeof b === 'string' && b.trim() === '' ? NaN : Number(b);
  if (Number.isFinite(na) && Number.isFinite(nb)) return na - nb;
  return Number.isFinite(na) ? 1 : Number.isFinite(nb) ? -1 : 0;
}

interface DecimalDisplayOptions {
  minFractionDigits?: number;
  maxFractionDigits?: number;
  trimZeros?: boolean;
}

export function formatDecimalDisplay(value: unknown, options: DecimalDisplayOptions = {}): string | null {
  const { minFractionDigits = 0, maxFractionDigits, trimZeros = true } = options;
  const cacheKey = typeof value === 'string' && value.length <= MAX_DECIMAL_INPUT_LENGTH
    ? `${minFractionDigits}:${maxFractionDigits ?? ''}:${trimZeros ? 1 : 0}:${value}`
    : null;
  if (cacheKey !== null) {
    const cached = decimalDisplayCache.get(cacheKey);
    if (cached !== undefined) return cached;
  }
  const parsed = parseSignedDecimal(value);
  if (!parsed) {
    if (cacheKey !== null) setDecimalCache(decimalDisplayCache, cacheKey, null);
    return null;
  }
  let { n, s } = parsed;
  if (maxFractionDigits !== undefined && s > maxFractionDigits) {
    const factor = 10n ** BigInt(s - maxFractionDigits);
    const half = factor / 2n;
    n = n >= 0n ? (n + half) / factor : -((-n + half) / factor);
    s = maxFractionDigits;
  }
  if (!trimZeros && s < minFractionDigits) {
    n *= 10n ** BigInt(minFractionDigits - s);
    s = minFractionDigits;
  }
  if (n === 0n) {
    const zero = !trimZeros && minFractionDigits > 0 ? `0.${'0'.repeat(minFractionDigits)}` : '0';
    if (cacheKey !== null) setDecimalCache(decimalDisplayCache, cacheKey, zero);
    return zero;
  }
  const negative = n < 0n;
  const abs = negative ? -n : n;
  const digits = abs.toString().padStart(s + 1, '0');
  const split = digits.length - s;
  const whole = digits.slice(0, split).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  let fraction = s > 0 ? digits.slice(split) : '';
  if (trimZeros) {
    fraction = fraction.replace(/0+$/, '');
    if (fraction.length < minFractionDigits) fraction = fraction.padEnd(minFractionDigits, '0');
  }
  const unsigned = fraction ? `${whole}.${fraction}` : whole;
  const formatted = negative ? `-${unsigned}` : unsigned;
  if (cacheKey !== null) setDecimalCache(decimalDisplayCache, cacheKey, formatted);
  return formatted;
}

export function mulFixed(a: Fixed, b: Fixed): Fixed {
  return { n: a.n * b.n, s: a.s + b.s };
}

export function addFixed(a: Fixed, b: Fixed): Fixed {
  const [la, rb, scale] = scaleDecimalPair(a, b);
  return { n: la + rb, s: scale };
}

export function subFixed(a: Fixed, b: Fixed): Fixed {
  const [la, rb, scale] = scaleDecimalPair(a, b);
  return { n: la - rb, s: scale };
}

export function divFixed(a: Fixed, b: Fixed, resultScale: number): Fixed {
  if (b.n === 0n) return { n: 0n, s: resultScale };
  const shift = resultScale + b.s - a.s;
  if (shift >= 0) {
    const num = a.n * 10n ** BigInt(shift);
    return { n: (num + b.n / 2n) / b.n, s: resultScale };
  }
  const den = b.n * 10n ** BigInt(-shift);
  return { n: (a.n + den / 2n) / den, s: resultScale };
}

export function cmpFixed(a: Fixed, b: Fixed): number {
  const [la, rb] = scaleDecimalPair(a, b);
  return la < rb ? -1 : la > rb ? 1 : 0;
}

export function rescaleFixed(value: Fixed, targetScale: number): Fixed {
  if (targetScale >= value.s) {
    return { n: rescaleDecimal(value, targetScale), s: targetScale };
  }
  const factor = 10n ** BigInt(value.s - targetScale);
  const half = factor / 2n;
  const rounded = value.n >= 0n ? (value.n + half) / factor : (value.n - half) / factor;
  return { n: rounded, s: targetScale };
}

export function roundToPrecision(value: Fixed, step: Fixed | null, mode: 'floor' | 'round', fallbackScale: number): Fixed {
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

export function trimFixed(value: Fixed, maxDecimals: number): string {
  if (value.s <= maxDecimals) return formatDecimal(value.n, value.s);
  const factor = 10n ** BigInt(value.s - maxDecimals);
  return formatDecimal((value.n + factor / 2n) / factor, maxDecimals);
}
