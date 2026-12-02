import type { GlobalConfig, GridConfig, MartingaleConfig, TrendConfig } from './types';
import { directionLabel, maxPositionPolicyLabel, supertrendStopModeLabel, trendTemplateLabel } from './format';
import { sameDecimal } from './gridPreview';
type Editable = Omit<GridConfig, 'post_only'>;
export interface FieldChange { key: keyof Editable; label: string; before: string; after: string; risky: boolean }
export interface MartingaleFieldChange {
  key: keyof MartingaleConfig;
  label: string;
  before: string;
  after: string;
  risky: boolean;
  scope: 'immediate' | 'next_round';
}

const fields: { key: keyof Editable; label: string; risky: boolean; show: (config: Editable) => string; equals?: (a: Editable, b: Editable) => boolean }[] = [
  { key: 'direction', label: '交易方向', risky: true, show: c => directionLabel(c.direction) },
  { key: 'grid_interval', label: '网格间距', risky: false, show: c => String(c.grid_interval) },
  { key: 'order_amount_usdc', label: '每格金额', risky: true, show: c => String(c.order_amount_usdc) },
  { key: 'buy_window', label: '买单窗口', risky: false, show: c => String(c.buy_window) },
  { key: 'sell_window', label: '卖单窗口', risky: false, show: c => String(c.sell_window) },
  { key: 'min_price', label: '最低价格', risky: true, show: c => c.min_price ? String(c.min_price) : '未设置' },
  { key: 'max_price', label: '最高价格', risky: true, show: c => c.max_price ? String(c.max_price) : '未设置' },
  { key: 'max_position_usdc', label: '最大持仓名义价值', risky: true, show: c => c.max_position_usdc ? String(c.max_position_usdc) : '未设置' },
  { key: 'pause_on_max_position', label: '持仓上限处理方式', risky: true, show: c => maxPositionPolicyLabel(c), equals: (a, b) => maxPositionPolicyLabel(a) === maxPositionPolicyLabel(b) },
  { key: 'min_liquidation_distance_pct', label: '强平距离阈值', risky: true, show: c => c.min_liquidation_distance_pct ? `${c.min_liquidation_distance_pct}%` : '未设置' },
];

const blank = (value: unknown) => value === null || value === undefined || value === '';
const same = (a: unknown, b: unknown) => {
  if (blank(a) || blank(b)) return blank(a) && blank(b);
  if (sameDecimal(a, b)) return true;
  return a === b;
};

export function sameGridConfig(a: GridConfig, b: GridConfig): boolean {
  return a === b || (
    a.post_only === b.post_only
    && Boolean(a.pause_on_max_position) === Boolean(b.pause_on_max_position)
    && Boolean(a.cancel_opening_on_max_position) === Boolean(b.cancel_opening_on_max_position)
    && fields.every(({ key, equals }) => equals ? equals(a, b) : same(a[key], b[key]))
  );
}

/** Compare the saved configuration with the submitted one; numeric strings compare by value. */
export function diffGridConfig(before: Editable, after: Editable): FieldChange[] {
  return fields.flatMap(({ key, label, risky, show, equals }) =>
    (equals ? equals(before, after) : same(before[key], after[key])) ? [] : [{ key, label, risky, before: show(before), after: show(after) }]);
}

/** Every field of a new strategy, shown as it will be created. */
export function describeNewGridConfig(config: Editable): { label: string; value: string; risky: boolean }[] {
  return fields.map(({ label, risky, show }) => ({ label, risky, value: show(config) }));
}

const rsiText = (cfg: MartingaleConfig) => cfg.entry_rsi
  ? `${cfg.entry_rsi.interval} RSI(${cfg.entry_rsi.period}) ${cfg.direction === 'LONG' ? '≤' : '≥'} ${cfg.entry_rsi.threshold}`
  : '关闭（立即开首单）';

const sameRsi = (a: MartingaleConfig, b: MartingaleConfig) => {
  if (!a.entry_rsi && !b.entry_rsi) return true;
  if (!a.entry_rsi || !b.entry_rsi) return false;
  return a.entry_rsi.interval === b.entry_rsi.interval
    && a.entry_rsi.period === b.entry_rsi.period
    && same(a.entry_rsi.threshold, b.entry_rsi.threshold);
};

const trendEmaText = (cfg: MartingaleConfig) => cfg.trend_ema_filter
  ? `${cfg.trend_ema_filter.interval} EMA(${cfg.trend_ema_filter.period})`
  : '关闭';

const sameTrendEma = (a: MartingaleConfig, b: MartingaleConfig) => {
  if (!a.trend_ema_filter && !b.trend_ema_filter) return true;
  if (!a.trend_ema_filter || !b.trend_ema_filter) return false;
  return a.trend_ema_filter.interval === b.trend_ema_filter.interval
    && a.trend_ema_filter.period === b.trend_ema_filter.period;
};

const martingaleFields: {
  key: keyof MartingaleConfig;
  label: string;
  risky: boolean;
  scope: 'immediate' | 'next_round';
  show: (config: MartingaleConfig) => string;
  equals?: (a: MartingaleConfig, b: MartingaleConfig) => boolean;
}[] = [
  { key: 'direction', label: '交易方向', risky: true, scope: 'next_round', show: c => directionLabel(c.direction) },
  { key: 'base_order_usdc', label: '首单金额', risky: true, scope: 'next_round', show: c => String(c.base_order_usdc) },
  { key: 'safety_order_usdc', label: '安全单基础金额', risky: true, scope: 'next_round', show: c => String(c.safety_order_usdc) },
  { key: 'max_safety_orders', label: '最大安全单数', risky: true, scope: 'next_round', show: c => String(c.max_safety_orders) },
  { key: 'price_deviation_pct', label: '初始间距 (%)', risky: false, scope: 'next_round', show: c => `${c.price_deviation_pct}%` },
  { key: 'step_scale', label: '间距倍数', risky: false, scope: 'next_round', show: c => `${c.step_scale}x` },
  { key: 'volume_scale', label: '金额倍数', risky: true, scope: 'next_round', show: c => `${c.volume_scale}x` },
  { key: 'active_safety_window', label: '前置安全单窗口', risky: false, scope: 'next_round', show: c => String(c.active_safety_window) },
  { key: 'base_order_type', label: '首单类型', risky: false, scope: 'next_round', show: c => c.base_order_type === 'MARKET' ? '市价单' : '限价单' },
  { key: 'post_only_safety', label: '安全单只做 Maker', risky: false, scope: 'next_round', show: c => c.post_only_safety ? '开启' : '关闭', equals: (a, b) => Boolean(a.post_only_safety) === Boolean(b.post_only_safety) },
  { key: 'entry_rsi', label: '入场 RSI 过滤', risky: false, scope: 'next_round', show: rsiText, equals: sameRsi },
  { key: 'trend_ema_filter', label: '趋势过滤 EMA', risky: false, scope: 'next_round', show: trendEmaText, equals: sameTrendEma },
  { key: 'take_profit_pct', label: '止盈比例 (%)', risky: true, scope: 'immediate', show: c => `${c.take_profit_pct}%` },
  { key: 'trailing_tp_callback_pct', label: '追踪止盈回调 (%)', risky: true, scope: 'immediate', show: c => c.trailing_tp_callback_pct ? `${c.trailing_tp_callback_pct}%` : '关闭' },
  { key: 'stop_loss_pct', label: '硬止损比例 (%)', risky: true, scope: 'immediate', show: c => c.stop_loss_pct ? `${c.stop_loss_pct}%` : '关闭' },
  { key: 'stop_after_stop_loss', label: '止损后停止轮次', risky: false, scope: 'immediate', show: c => c.stop_after_stop_loss ? '停止并暂停' : '允许新轮', equals: (a, b) => Boolean(a.stop_after_stop_loss) === Boolean(b.stop_after_stop_loss) },
  { key: 'stop_loss_cooldown_bars', label: '止损冷却 K 线', risky: false, scope: 'immediate', show: c => (c.stop_loss_cooldown_bars ?? 0) > 0 ? `${c.stop_loss_cooldown_bars} 根` : '关闭', equals: (a, b) => (a.stop_loss_cooldown_bars ?? 0) === (b.stop_loss_cooldown_bars ?? 0) },
  { key: 'auto_restart', label: '止盈后自动开下一轮', risky: false, scope: 'immediate', show: c => c.auto_restart ? '开启' : '关闭', equals: (a, b) => Boolean(a.auto_restart) === Boolean(b.auto_restart) },
  { key: 'max_position_usdc', label: '最大持仓名义价值', risky: true, scope: 'immediate', show: c => c.max_position_usdc ? String(c.max_position_usdc) : '未设置' },
  { key: 'min_liquidation_distance_pct', label: '强平距离阈值', risky: true, scope: 'immediate', show: c => c.min_liquidation_distance_pct ? `${c.min_liquidation_distance_pct}%` : '未设置' },
];

export function sameMartingaleConfig(a: MartingaleConfig, b: MartingaleConfig): boolean {
  return a === b || martingaleFields.every(({ key, equals }) => equals ? equals(a, b) : same(a[key], b[key]));
}

export function diffMartingaleConfig(before: MartingaleConfig, after: MartingaleConfig): MartingaleFieldChange[] {
  return martingaleFields.flatMap(({ key, label, risky, scope, show, equals }) =>
    (equals ? equals(before, after) : same(before[key], after[key]))
      ? []
      : [{ key, label, risky, scope, before: show(before), after: show(after) }]);
}

export function describeNewMartingaleConfig(config: MartingaleConfig): { label: string; value: string; risky: boolean }[] {
  return martingaleFields.map(({ label, risky, show }) => ({ label, risky, value: show(config) }));
}

export interface TrendFieldChange {
  key: string;
  label: string;
  before: string;
  after: string;
  risky: boolean;
}

function describeTrendTemplate(c: TrendConfig): string {
  const t = c.template;
  if (t.template === 'donchian') {
    const ema = t.filter_ema_period ? ` · EMA${t.filter_ema_period} 过滤` : '';
    return `${trendTemplateLabel('donchian')} (${t.entry_period}/${t.exit_period}${ema})`;
  }
  if (t.template === 'dual_ema') {
    return `${trendTemplateLabel('dual_ema')} (${t.fast_period}/${t.slow_period}, 差值≥${t.min_spread_pct}%, 冷却${t.cooldown_bars}根)`;
  }
  return `${trendTemplateLabel('supertrend')} (ATR ${t.atr_period}, ×${t.multiplier}, ${supertrendStopModeLabel[t.stop_mode]})`;
}

function sameTrendTemplate(a: TrendConfig, b: TrendConfig): boolean {
  const ta = a.template;
  const tb = b.template;
  if (ta.template !== tb.template) return false;
  if (ta.template === 'donchian' && tb.template === 'donchian') {
    return ta.entry_period === tb.entry_period
      && ta.exit_period === tb.exit_period
      && (ta.filter_ema_period ?? null) === (tb.filter_ema_period ?? null);
  }
  if (ta.template === 'dual_ema' && tb.template === 'dual_ema') {
    return ta.fast_period === tb.fast_period
      && ta.slow_period === tb.slow_period
      && same(ta.min_spread_pct, tb.min_spread_pct)
      && ta.cooldown_bars === tb.cooldown_bars;
  }
  if (ta.template === 'supertrend' && tb.template === 'supertrend') {
    return ta.atr_period === tb.atr_period
      && same(ta.multiplier, tb.multiplier)
      && ta.stop_mode === tb.stop_mode;
  }
  return false;
}

function describeTrendSizing(c: TrendConfig): string {
  const s = c.sizing;
  if (s.mode === 'fixed_notional') {
    return `固定名义 ${s.order_usdc} USDC`;
  }
  return `固定风险 ${s.risk_usdc} USDC (ATR${s.atr_period} × ${s.stop_atr_mult}, 上限 ${s.max_position_usdc})`;
}

function sameTrendSizing(a: TrendConfig, b: TrendConfig): boolean {
  const sa = a.sizing;
  const sb = b.sizing;
  if (sa.mode !== sb.mode) return false;
  if (sa.mode === 'fixed_notional' && sb.mode === 'fixed_notional') {
    return same(sa.order_usdc, sb.order_usdc);
  }
  if (sa.mode === 'fixed_risk_atr' && sb.mode === 'fixed_risk_atr') {
    return same(sa.risk_usdc, sb.risk_usdc)
      && sa.atr_period === sb.atr_period
      && same(sa.stop_atr_mult, sb.stop_atr_mult)
      && same(sa.max_position_usdc, sb.max_position_usdc);
  }
  return false;
}

const trendFields: {
  key: string;
  label: string;
  risky: boolean;
  show: (c: TrendConfig) => string;
  equals: (a: TrendConfig, b: TrendConfig) => boolean;
}[] = [
  { key: 'direction', label: '交易方向', risky: true, show: c => directionLabel(c.direction), equals: (a, b) => a.direction === b.direction },
  { key: 'kline_interval', label: '信号周期', risky: true, show: c => c.kline_interval, equals: (a, b) => a.kline_interval === b.kline_interval },
  { key: 'template', label: '趋势信号模板', risky: true, show: describeTrendTemplate, equals: sameTrendTemplate },
  {
    key: 'adx_filter',
    label: 'ADX 震荡过滤',
    risky: false,
    show: c => c.adx_filter ? `ADX(${c.adx_filter.period}) ≥ ${c.adx_filter.min_adx}` : '关闭',
    equals: (a, b) => (!a.adx_filter && !b.adx_filter)
      || (!!a.adx_filter && !!b.adx_filter && a.adx_filter.period === b.adx_filter.period && same(a.adx_filter.min_adx, b.adx_filter.min_adx)),
  },
  { key: 'sizing', label: '单笔仓位模式', risky: true, show: describeTrendSizing, equals: sameTrendSizing },
  { key: 'atr_period', label: '风控 ATR 周期', risky: false, show: c => `${c.atr_period}`, equals: (a, b) => a.atr_period === b.atr_period },
  { key: 'stop_atr_mult', label: '初始止损 ATR 倍数', risky: true, show: c => c.stop_atr_mult ? `${c.stop_atr_mult} × ATR` : '未设置', equals: (a, b) => same(a.stop_atr_mult, b.stop_atr_mult) },
  { key: 'trailing_activation_pct', label: '移动止损激活门槛', risky: false, show: c => c.trailing_activation_pct ? `${c.trailing_activation_pct}%` : '立即启用', equals: (a, b) => same(a.trailing_activation_pct, b.trailing_activation_pct) },
  { key: 'trailing_callback_pct', label: '百分比回撤移动止损', risky: true, show: c => c.trailing_callback_pct ? `${c.trailing_callback_pct}%` : '关闭', equals: (a, b) => same(a.trailing_callback_pct, b.trailing_callback_pct) },
  { key: 'trailing_atr_mult', label: 'ATR 吊灯移动止损倍数', risky: true, show: c => c.trailing_atr_mult ? `${c.trailing_atr_mult} × ATR` : '关闭', equals: (a, b) => same(a.trailing_atr_mult, b.trailing_atr_mult) },
  { key: 'sl_update_debounce_pct', label: '止损移位防抖阈值', risky: false, show: c => `${c.sl_update_debounce_pct}%`, equals: (a, b) => same(a.sl_update_debounce_pct, b.sl_update_debounce_pct) },
  { key: 'max_position_usdc', label: '最大持仓名义价值', risky: true, show: c => c.max_position_usdc ? String(c.max_position_usdc) : '未设置', equals: (a, b) => same(a.max_position_usdc, b.max_position_usdc) },
  { key: 'min_liquidation_distance_pct', label: '强平距离阈值', risky: true, show: c => c.min_liquidation_distance_pct ? `${c.min_liquidation_distance_pct}%` : '未设置', equals: (a, b) => same(a.min_liquidation_distance_pct, b.min_liquidation_distance_pct) },
];

export function sameTrendConfig(a: TrendConfig, b: TrendConfig): boolean {
  return a === b || trendFields.every(({ equals }) => equals(a, b));
}

export function diffTrendConfig(before: TrendConfig, after: TrendConfig): TrendFieldChange[] {
  return trendFields.flatMap(({ key, label, risky, show, equals }) =>
    equals(before, after) ? [] : [{ key, label, risky, before: show(before), after: show(after) }]);
}

export function describeNewTrendConfig(config: TrendConfig): { label: string; value: string; risky: boolean }[] {
  return trendFields.map(({ label, risky, show }) => ({ label, risky, value: show(config) }));
}

export function diffGlobalConfig(
  baseline: GlobalConfig | null | undefined,
  values: {
    paper_initial_balance?: string | null;
    global_max_position_notional?: string | null;
    pause_on_zero_available_margin?: boolean;
    min_available_margin_pct?: string | null;
    api_key?: string;
    api_secret?: string;
    clear_api_credentials?: boolean;
    clear_telegram_credentials?: boolean;
    clear_ntfy_credentials?: boolean;
  },
): string[] {
  const changes: string[] = [];
  const nextPaper = values.paper_initial_balance || '10000', basePaper = baseline?.paper_initial_balance || '10000';
  if (nextPaper !== basePaper && !sameDecimal(nextPaper, basePaper)) {
    changes.push(`模拟盘初始资金：${values.paper_initial_balance || '10000（恢复默认）'}`);
  }
  const nextNotional = values.global_max_position_notional || null, baseNotional = baseline?.global_max_position_notional || null;
  if (nextNotional !== baseNotional && !sameDecimal(nextNotional, baseNotional)) {
    changes.push(`全局最大持仓金额：${values.global_max_position_notional || '关闭'}`);
  }
  if (!!values.pause_on_zero_available_margin !== !!baseline?.pause_on_zero_available_margin) {
    changes.push(`保证金不足时暂停：${values.pause_on_zero_available_margin ? '开启' : '关闭'}`);
  }
  const nextMarginPct = values.min_available_margin_pct || null, baseMarginPct = baseline?.min_available_margin_pct || null;
  if (nextMarginPct !== baseMarginPct && !sameDecimal(nextMarginPct, baseMarginPct)) {
    changes.push(`可用保证金比例下限：${values.min_available_margin_pct ? `${values.min_available_margin_pct}%` : '关闭'}`);
  }
  if (values.clear_api_credentials) {
    changes.push('清除已保存的 API Key 和 Secret（所有交易对将以模拟盘运行并保持暂停）');
  } else if (values.api_key?.trim() || values.api_secret?.trim()) {
    changes.push(baseline?.has_api_key ? '更新 API Key 或 Secret（所有交易对将以新账户实盘运行并保持暂停）' : '配置 API Key 和 Secret（所有交易对将以实盘运行并保持暂停）');
  }
  if (values.clear_telegram_credentials) changes.push('清除已保存的 Telegram 凭证');
  if (values.clear_ntfy_credentials) changes.push('清除已保存的 ntfy 凭证');
  return changes;
}
