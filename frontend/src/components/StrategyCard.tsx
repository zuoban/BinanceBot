import { memo, useMemo } from 'react';
import { Link } from 'react-router-dom';
import { Button, Card, Popover, Space } from 'antd';
import { ArrowRightOutlined, EyeOutlined } from '@ant-design/icons';
import { strategyKey, strategyRoute } from '../lib/api';
import { sameGridConfig, sameMartingaleConfig, sameTrendConfig } from '../lib/configDiff';
import { compactNumber as number, martingalePhaseLabel, maxPositionPolicyLabel, positivePrice, quantity, trendPositionStateLabel, trendTemplateLabel, trimFractionZeros } from '../lib/format';
import { entryChange, entryPriceText, positionAmountText, quoteAsset } from '../lib/portfolio';
import type { GridConfig, MartingaleConfig, MartingaleRuntimeSummary, Overview, Pair, TrendConfig, TrendRuntimeSummary } from '../lib/types';
import { ControlResultBanner, DirectionTag, DirectionText, Pnl, StatusTag, StrategyTypeTag } from './Common';
import { StrategyMenu, StrategyToggle } from './StrategyMenu';

export const toPair = (e: Overview['pairs'][number]): Pair => ({
  ...(e.snapshot.strategy_id !== undefined && { strategy_id: e.snapshot.strategy_id }),
  ...(e.snapshot.strategy_type !== undefined && { strategy_type: e.snapshot.strategy_type }),
  ...(e.snapshot.strategy_name !== undefined && { strategy_name: e.snapshot.strategy_name }),
  ...(e.snapshot.position_side !== undefined && { position_side: e.snapshot.position_side }),
  symbol: e.snapshot.symbol,
  status: e.snapshot.status,
  mode: e.mode,
  grid_config: e.snapshot.grid_config,
  ...(e.snapshot.martingale_config !== undefined && { martingale_config: e.snapshot.martingale_config }),
  ...(e.snapshot.trend_config !== undefined && { trend_config: e.snapshot.trend_config }),
  scoped: e.scoped,
  ...(e.snapshot.account_scope !== undefined && { account_scope: e.snapshot.account_scope }),
});

function sameMartingaleState(a?: MartingaleRuntimeSummary | null, b?: MartingaleRuntimeSummary | null): boolean {
  if (!a && !b) return true;
  if (!a || !b) return false;
  return a.phase === b.phase
    && a.round_id === b.round_id
    && a.filled_safety_orders === b.filled_safety_orders
    && a.max_safety_orders === b.max_safety_orders
    && a.base_entry_price === b.base_entry_price
    && a.avg_entry_price === b.avg_entry_price
    && a.take_profit_price === b.take_profit_price
    && a.stop_loss_price === b.stop_loss_price
    && a.trailing_peak_price === b.trailing_peak_price
    && a.last_rsi === b.last_rsi
    && a.last_trend_ema === b.last_trend_ema
    && (a.cooldown_remaining_bars ?? 0) === (b.cooldown_remaining_bars ?? 0)
    && Boolean(a.pending_next_round_config) === Boolean(b.pending_next_round_config);
}

function sameTrendState(a?: TrendRuntimeSummary | null, b?: TrendRuntimeSummary | null): boolean {
  if (!a && !b) return true;
  if (!a || !b) return false;
  return a.position_state === b.position_state
    && a.entry_price === b.entry_price
    && a.stop_loss_price === b.stop_loss_price
    && a.trailing_stop_price === b.trailing_stop_price
    && a.last_signal === b.last_signal
    && a.cooldown_remaining === b.cooldown_remaining
    && a.latest_adx === b.latest_adx
    && a.awaiting_post_resume_bar === b.awaiting_post_resume_bar;
}

const StrategyConfigPopover = memo(function StrategyConfigPopover({
  pair,
  config,
  martingaleConfig,
  trendConfig,
  quoteUnit,
}: {
  pair: Pick<Pair, 'symbol' | 'strategy_id' | 'strategy_type'>;
  config: GridConfig;
  martingaleConfig?: MartingaleConfig | null;
  trendConfig?: TrendConfig | null;
  quoteUnit: string;
}) {
  if (pair.strategy_type === 'trend' && trendConfig) {
    const t = trendConfig.template;
    const tplDesc = t.template === 'donchian'
      ? `唐奇安 ${t.entry_period}/${t.exit_period}${t.filter_ema_period ? ` (EMA${t.filter_ema_period})` : ''}`
      : t.template === 'dual_ema'
        ? `双 EMA ${t.fast_period}/${t.slow_period} (≥${trimFractionZeros(t.min_spread_pct)}%, 冷却${t.cooldown_bars})`
        : `Supertrend (${t.atr_period}, ×${trimFractionZeros(t.multiplier)})`;
    const sizingDesc = trendConfig.sizing.mode === 'fixed_notional'
      ? `固定名义 ${trimFractionZeros(trendConfig.sizing.order_usdc)}${quoteUnit}`
      : `ATR 风险 ${trimFractionZeros(trendConfig.sizing.risk_usdc)}${quoteUnit} (上限 ${trimFractionZeros(trendConfig.sizing.max_position_usdc)}${quoteUnit})`;
    return <div className="strategy-config-popover">
      <dl>
        <div><dt>交易方向</dt><dd><DirectionText direction={trendConfig.direction} /></dd></div>
        <div><dt>信号周期 / 模板</dt><dd>{trendConfig.kline_interval} · {tplDesc}</dd></div>
        <div><dt>ADX 震荡过滤</dt><dd>{trendConfig.adx_filter ? `ADX(${trendConfig.adx_filter.period}) ≥ ${trimFractionZeros(trendConfig.adx_filter.min_adx)}` : '关闭'}</dd></div>
        <div><dt>定仓方式</dt><dd>{sizingDesc}</dd></div>
        <div><dt>初始止损</dt><dd>{trendConfig.stop_atr_mult ? `${trimFractionZeros(trendConfig.stop_atr_mult)} × ATR(${trendConfig.atr_period})` : '关闭'}</dd></div>
        <div><dt>移动止损</dt><dd>{trendConfig.trailing_callback_pct ? `${trimFractionZeros(trendConfig.trailing_callback_pct)}%` : '关闭'}{trendConfig.trailing_atr_mult ? ` · ${trimFractionZeros(trendConfig.trailing_atr_mult)}×ATR` : ''}</dd></div>
        <div><dt>防抖阈值</dt><dd>{trimFractionZeros(trendConfig.sl_update_debounce_pct)}%</dd></div>
      </dl>
      <Link to={strategyRoute(pair, true)}>查看完整配置 <ArrowRightOutlined /></Link>
    </div>;
  }
  if (pair.strategy_type === 'martingale' && martingaleConfig) {
    return <div className="strategy-config-popover">
      <dl>
        <div><dt>交易方向</dt><dd><DirectionText direction={martingaleConfig.direction} /></dd></div>
        <div><dt>首单 / 安全单</dt><dd>{trimFractionZeros(martingaleConfig.base_order_usdc)} / {trimFractionZeros(martingaleConfig.safety_order_usdc)}{quoteUnit}</dd></div>
        <div><dt>最大安全单 / 窗口</dt><dd>{martingaleConfig.max_safety_orders} 单（前置 {martingaleConfig.active_safety_window} 单）</dd></div>
        <div><dt>间距 / 倍数 / 金额倍数</dt><dd>{trimFractionZeros(martingaleConfig.price_deviation_pct)}% / {trimFractionZeros(martingaleConfig.step_scale)}x / {trimFractionZeros(martingaleConfig.volume_scale)}x</dd></div>
        <div><dt>止盈 / 追踪回调</dt><dd>{trimFractionZeros(martingaleConfig.take_profit_pct)}% / {martingaleConfig.trailing_tp_callback_pct ? `${trimFractionZeros(martingaleConfig.trailing_tp_callback_pct)}%` : '关闭'}</dd></div>
        <div><dt>硬止损</dt><dd>{martingaleConfig.stop_loss_pct ? `${trimFractionZeros(martingaleConfig.stop_loss_pct)}%` : '关闭'}</dd></div>
        <div><dt>RSI 入场过滤</dt><dd>{martingaleConfig.entry_rsi ? `${martingaleConfig.entry_rsi.interval} RSI(${martingaleConfig.entry_rsi.period}) ${martingaleConfig.direction === 'LONG' ? '≤' : '≥'} ${trimFractionZeros(martingaleConfig.entry_rsi.threshold)}` : '关闭'}</dd></div>
        <div><dt>趋势 EMA 过滤</dt><dd>{martingaleConfig.trend_ema_filter ? `${martingaleConfig.trend_ema_filter.interval} EMA(${martingaleConfig.trend_ema_filter.period})` : '关闭'}</dd></div>
        <div><dt>轮次策略</dt><dd>{martingaleConfig.auto_restart ? '止盈自动新轮' : '止盈后暂停'} · {martingaleConfig.stop_after_stop_loss ? '止损后暂停' : '止损后允许新轮'}{(martingaleConfig.stop_loss_cooldown_bars ?? 0) > 0 ? ` · 冷却${martingaleConfig.stop_loss_cooldown_bars}根` : ''}</dd></div>
      </dl>
      <Link to={strategyRoute(pair, true)}>查看完整配置 <ArrowRightOutlined /></Link>
    </div>;
  }
  return <div className="strategy-config-popover">
    <dl>
      <div><dt>交易方向</dt><dd><DirectionText direction={config.direction} /></dd></div>
      <div><dt>网格间距</dt><dd>{trimFractionZeros(config.grid_interval)}{quoteUnit}</dd></div>
      <div><dt>每格金额</dt><dd>{trimFractionZeros(config.order_amount_usdc)}{quoteUnit}</dd></div>
      <div><dt>买单 / 卖单窗口</dt><dd>{config.buy_window} / {config.sell_window}</dd></div>
      <div><dt>最低价格</dt><dd>{config.min_price == null ? '未设置' : trimFractionZeros(config.min_price)}</dd></div>
      <div><dt>最高价格</dt><dd>{config.max_price == null ? '未设置' : trimFractionZeros(config.max_price)}</dd></div>
      <div><dt>最大持仓名义价值</dt><dd>{config.max_position_usdc == null ? '未设置' : `${trimFractionZeros(config.max_position_usdc)}${quoteUnit}`}</dd></div>
      <div><dt>持仓上限处理方式</dt><dd>{maxPositionPolicyLabel(config)}</dd></div>
      <div><dt>强平距离阈值</dt><dd>{config.min_liquidation_distance_pct == null ? '未设置' : `${trimFractionZeros(config.min_liquidation_distance_pct)}%`}</dd></div>
      <div><dt>仅挂单</dt><dd>{config.post_only ? '开启' : '关闭'}</dd></div>
    </dl>
    <Link to={strategyRoute(pair, true)}>查看完整配置 <ArrowRightOutlined /></Link>
  </div>;
});

export const StrategyCard = memo(function StrategyCard({
  entry,
  stale,
  buyCount,
  sellCount,
  controlResult,
  clearResult,
}: {
  entry: Overview['pairs'][number];
  stale: boolean;
  buyCount: number | null;
  sellCount: number | null;
  controlResult?: string;
  clearResult?: (symbol: string) => void;
}) {
  const { snapshot: s } = entry;
  const pair = useMemo(() => toPair(entry), [entry]);
  const quote = quoteAsset(s.symbol, s.account.asset), quoteSuffix = quote ? ` / ${quote}` : '', quoteUnit = quote ? ` ${quote}` : '';
  const change = entryChange(s.position, s.ticker.mark_price);
  const key = strategyKey(pair);
  const isMartingale = s.strategy_type === 'martingale';
  const isTrend = s.strategy_type === 'trend';
  const activeDirection = (isMartingale ? s.martingale_config?.direction : isTrend ? s.trend_config?.direction : undefined) ?? s.grid_config.direction;
  const mState = s.martingale_state;
  const tState = s.trend_state;
  const tCfg = s.trend_config;
  const effectiveStop = tState?.trailing_stop_price ?? tState?.stop_loss_price;
  const ariaIdent = s.strategy_name ? `${s.symbol}（${s.strategy_name}）` : s.symbol;
  return <Card className="strategy-card">
    <div className="section-line strategy-card-heading">
      <div className="strategy-identity">
        <Link className="pair-name" to={strategyRoute(pair)}>{s.symbol}</Link>
        {s.strategy_name && <span className="muted strategy-card-name">{s.strategy_name}</span>}
      </div>
      <Space className="strategy-card-actions"><Popover trigger="click" placement="bottom" title={`${ariaIdent} 策略配置`} content={<StrategyConfigPopover pair={pair} config={s.grid_config} martingaleConfig={s.martingale_config} trendConfig={s.trend_config} quoteUnit={quoteUnit} />}><Button size="small" icon={<EyeOutlined />} aria-label={`查看 ${ariaIdent} 策略配置`} /></Popover><StrategyToggle pair={pair} stale={stale} /><StrategyMenu pair={pair} stale={stale} /></Space>
    </div>
    <div className="strategy-main">
      <div className="strategy-price"><span className="muted">标记价格{quoteSuffix}</span><strong>{positivePrice(s.ticker.mark_price, true)}</strong></div>
      <div className="strategy-tags"><StrategyTypeTag type={s.strategy_type} /><DirectionTag direction={activeDirection} /><StatusTag status={s.status} /></div>
    </div>
    <div className="strategy-metrics" aria-label={`${ariaIdent} 策略指标`}>
      <div><span>持仓金额{quoteSuffix}</span><strong>{number(positionAmountText(s))}</strong></div>
      <div><span>持仓数量</span><strong>{quantity(s.position.size)}</strong></div>
      <div><span>开仓价格</span><strong>{entryPriceText(s.position, true)}</strong></div>
      <div><span>涨跌幅</span><strong className={change.className}>{change.text}</strong></div>
      <div><span>已实现盈亏{quoteSuffix}</span><strong><Pnl value={s.stats.total_realized_pnl} compact /></strong></div>
      <div><span>未实现盈亏{quoteSuffix}</span><strong><Pnl value={s.position.unrealized_pnl} compact /></strong></div>
      {isMartingale ? <>
        <div><span>轮次与安全单</span><strong>{mState ? `#${mState.round_id} · ${mState.filled_safety_orders}/${mState.max_safety_orders}` : '等待初始化'}</strong></div>
        <div><span>阶段 / 止盈 / 止损</span><strong>{mState ? `${martingalePhaseLabel[mState.phase] ?? mState.phase}${mState.take_profit_price ? ` · 盈 ${positivePrice(mState.take_profit_price, true)}` : ''}${mState.stop_loss_price ? ` / 损 ${positivePrice(mState.stop_loss_price, true)}` : ''}` : '待启动'}</strong></div>
      </> : isTrend ? <>
        <div><span>模板与状态</span><strong>{trendTemplateLabel(tCfg?.template.template)}{tCfg ? ` (${tCfg.kline_interval})` : ''} · {tState ? trendPositionStateLabel[tState.position_state] : '待启动'}</strong></div>
        <div><span>止损 / 保护</span><strong>{effectiveStop ? `损 ${positivePrice(effectiveStop, true)}` : '未持仓'}{tState?.awaiting_post_resume_bar ? ' · 待收线确认' : tState?.last_signal ? ` · ${tState.last_signal}` : ''}</strong></div>
      </> : <>
        <div><span>今日成交</span><strong>{buyCount !== null && sellCount !== null ? buyCount + sellCount : '--'} <small>笔</small></strong></div>
        <div><span>买单 / 卖单</span><strong>{buyCount ?? '--'} <small>/</small> {sellCount ?? '--'}</strong></div>
      </>}
    </div>
    <ControlResultBanner symbol={key} result={controlResult} clearResult={clearResult} variant="inline" />
  </Card>;
}, (prev, next) => {
  if (prev.stale !== next.stale || prev.buyCount !== next.buyCount || prev.sellCount !== next.sellCount || prev.controlResult !== next.controlResult || prev.clearResult !== next.clearResult) return false;
  const a = prev.entry, b = next.entry;
  if (a === b) return true;
  const sa = a.snapshot, sb = b.snapshot;
  const sameMartingaleCfg = (!sa.martingale_config && !sb.martingale_config)
    || (!!sa.martingale_config && !!sb.martingale_config && sameMartingaleConfig(sa.martingale_config, sb.martingale_config));
  const sameTrendCfg = (!sa.trend_config && !sb.trend_config)
    || (!!sa.trend_config && !!sb.trend_config && sameTrendConfig(sa.trend_config, sb.trend_config));
  return a.mode === b.mode && a.scoped === b.scoped && sa.account_scope === sb.account_scope && sa.strategy_id === sb.strategy_id && sa.strategy_type === sb.strategy_type && sa.strategy_name === sb.strategy_name && sa.symbol === sb.symbol && sa.status === sb.status &&
    sa.account.asset === sb.account.asset &&
    sa.ticker.mark_price === sb.ticker.mark_price &&
    sa.position.size === sb.position.size && sa.position.entry_price === sb.position.entry_price &&
    sa.position.mark_price === sb.position.mark_price && sa.position.unrealized_pnl === sb.position.unrealized_pnl &&
    sa.stats.total_realized_pnl === sb.stats.total_realized_pnl &&
    sameGridConfig(sa.grid_config, sb.grid_config) &&
    sameMartingaleCfg &&
    sameMartingaleState(sa.martingale_state, sb.martingale_state) &&
    sameTrendCfg &&
    sameTrendState(sa.trend_state, sb.trend_state);
});
