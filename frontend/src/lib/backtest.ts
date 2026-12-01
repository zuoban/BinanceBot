import { formatDecimal, parseSignedDecimal } from './decimal';
import { number } from './format';
import type { GridConfig, MartingaleConfig, StrategyType, TrendConfig, TrendDirectionMode } from './types';

export const MAX_WEB_BACKTEST_DAYS = 1825;
export const MAX_WEB_BACKTEST_CANDLES = 45_000;

export const BACKTEST_INTERVAL_OPTIONS = [
  { value: '1m', label: '1 分钟' },
  { value: '3m', label: '3 分钟' },
  { value: '5m', label: '5 分钟' },
  { value: '15m', label: '15 分钟' },
  { value: '30m', label: '30 分钟' },
  { value: '1h', label: '1 小时' },
  { value: '2h', label: '2 小时' },
  { value: '4h', label: '4 小时' },
  { value: '6h', label: '6 小时' },
  { value: '12h', label: '12 小时' },
  { value: '1d', label: '1 天' },
] as const;

export const BACKTEST_DAY_PRESETS = [1, 7, 14, 30, 90, 180, 365, 730, 1095, 1825] as const;

export function formatBacktestDayPresetLabel(days: number): string {
  return days >= 365 && days % 365 === 0 ? `${days / 365}年` : `${days}天`;
}

const INTERVAL_MINUTES: Record<string, number> = {
  '1m': 1,
  '3m': 3,
  '5m': 5,
  '15m': 15,
  '30m': 30,
  '1h': 60,
  '2h': 120,
  '4h': 240,
  '6h': 360,
  '8h': 480,
  '12h': 720,
  '1d': 1440,
  '3d': 4320,
  '1w': 10080,
  '1M': 43200,
};

export function estimateBacktestCandles(interval: string, days: number): number | null {
  const minutes = INTERVAL_MINUTES[interval];
  if (!minutes || !Number.isFinite(days) || days <= 0) return null;
  return Math.floor((Math.floor(days) * 1440) / minutes);
}

export function formatFundingImpact(funding: string): { text: string; tone: 'positive' | 'negative' | 'neutral' } {
  const parsed = parseSignedDecimal(funding);
  if (!parsed || parsed.n === 0n) {
    return { text: '0.00', tone: 'neutral' };
  }
  const impact = formatDecimal(-parsed.n, parsed.s);
  const formatted = number(impact, 4);
  if (parsed.n < 0n) {
    return { text: formatted.startsWith('+') ? formatted : `+${formatted}`, tone: 'positive' };
  }
  return { text: formatted, tone: 'negative' };
}

export interface BacktestRoutePrefill {
  strategy_type?: StrategyType;
  symbol?: string;
  direction?: TrendDirectionMode;
  grid_interval?: string;
  order_amount_usdc?: string;
  buy_window?: number;
  sell_window?: number;
  min_price?: string | null;
  max_price?: string | null;
  max_position_usdc?: string | null;
  pause_on_max_position?: boolean;
  cancel_opening_on_max_position?: boolean;
  min_liquidation_distance_pct?: string | null;
  martingale_config?: MartingaleConfig;
  trend_config?: TrendConfig;
}

export function buildBacktestPrefillFromGrid(config: Partial<GridConfig>): BacktestRoutePrefill {
  const symbol = config.symbol?.trim().toUpperCase();
  return {
    strategy_type: 'grid',
    symbol: symbol || undefined,
    direction: config.direction,
    grid_interval: config.grid_interval != null && config.grid_interval !== '' ? String(config.grid_interval) : undefined,
    order_amount_usdc: config.order_amount_usdc != null && config.order_amount_usdc !== '' ? String(config.order_amount_usdc) : undefined,
    buy_window: config.buy_window,
    sell_window: config.sell_window,
    min_price: config.min_price ? String(config.min_price) : null,
    max_price: config.max_price ? String(config.max_price) : null,
    max_position_usdc: config.max_position_usdc ? String(config.max_position_usdc) : null,
    pause_on_max_position: Boolean(config.pause_on_max_position),
    cancel_opening_on_max_position: Boolean(config.cancel_opening_on_max_position),
    min_liquidation_distance_pct: config.min_liquidation_distance_pct ? String(config.min_liquidation_distance_pct) : null,
  };
}

export function buildBacktestPrefillFromMartingale(symbolInput: string | undefined, config: MartingaleConfig): BacktestRoutePrefill {
  const symbol = symbolInput?.trim().toUpperCase();
  return {
    strategy_type: 'martingale',
    symbol: symbol || undefined,
    direction: config.direction,
    martingale_config: config,
  };
}

export function buildBacktestPrefillFromTrend(symbolInput: string | undefined, config: TrendConfig): BacktestRoutePrefill {
  const symbol = symbolInput?.trim().toUpperCase();
  return {
    strategy_type: 'trend',
    symbol: symbol || undefined,
    direction: config.direction,
    trend_config: config,
  };
}
