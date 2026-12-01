import { Suspense, lazy, useContext, useMemo, useRef, type ReactNode } from 'react';
import { useNavigate, useParams } from 'react-router-dom';
import { Alert, Button, Card, Col, Descriptions, Progress, Row, Statistic, Tabs, Tag } from 'antd';
import { SettingOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { api, pairPath, pairRoute, strategyKey, strategyRoute } from '../lib/api';
import { usePairSnapshot, usePairs } from '../lib/queries';
import { subSignedDecimals } from '../lib/decimal';
import { beijingClockFormat, cnyText, isValidEpochMs, martingalePhaseLabel, number, positivePrice, quantity, ratioText, trendPositionStateLabel, trendTemplateLabel, trimFractionZeros } from '../lib/format';
import { entryPriceText, quoteAsset, todayTradeCounts } from '../lib/portfolio';
import { AccountsContext } from '../lib/session';
import type { AccountObservation, Log, Pair, Snapshot, Trade } from '../lib/types';
import { ControlResultBanner, DirectionTag, DirectionText, FreshnessText, ModeTag, PageBreadcrumb, PageTitle, Pnl, SignalChip, StatusTag, StrategyTypeTag } from '../components/Common';
import { ErrorNotice } from '../components/ErrorNotice';
import { PairControls, useControls } from '../components/Controls';
import { DepthChart, HourlyChart } from '../components/Charts';
import { HistoryActions } from '../components/HistoryActions';
import { LoadErrorBoundary } from '../components/LoadErrorBoundary';
import { DetailLoading } from '../components/Loading';
import { useDocumentTitle } from '../lib/documentTitle';
import { useUrlParam } from '../lib/urlState';
import { useAccountGroups, useBeijingDay } from '../lib/useNow';
import { sameLogs, sameTrades } from '../lib/tableEqual';

const OrdersTable = lazy(() => import('../components/DataTables').then(m => ({ default: m.OrdersTable })));
const TradesTable = lazy(() => import('../components/DataTables').then(m => ({ default: m.TradesTable })));
const LogsTable = lazy(() => import('../components/DataTables').then(m => ({ default: m.LogsTable })));

const detailTabs = ['monitor', 'orders', 'trades', 'logs'] as const;
const EMPTY_TRADES: Trade[] = [];
const EMPTY_LOGS: Log[] = [];

function LazyTabTable({ label, activeTab, children }: { label: string; activeTab: string; children: ReactNode }) {
  return <LoadErrorBoundary label={label} resetKey={activeTab}>
    <Suspense fallback={<div className="history-empty history-plot-loading" role="status">正在加载{label}…</div>}>{children}</Suspense>
  </LoadErrorBoundary>;
}

export function resolveTrades(snapshot: Snapshot | undefined, fetched: Trade[] | undefined, isError: boolean, fetchedAt: number, snapshotAt: number): Trade[] {
  const recent = snapshot?.recent_trades ?? [];
  if (!snapshot) return recent;
  const scopedRecent = recent.filter(trade => trade.symbol === snapshot.symbol && trade.mode === snapshot.mode);
  if (isError || !Array.isArray(fetched) || !fetchedAt) return scopedRecent;
  const scoped = fetched.filter(trade => trade.symbol === snapshot.symbol && trade.mode === snapshot.mode);
  if ((fetchedAt > snapshotAt && scoped.length === 0) || (snapshotAt >= fetchedAt && snapshot.stats.total_trades === 0)) return [];
  if (snapshotAt > fetchedAt && snapshot.stats.total_trades <= scopedRecent.length) {
    const fetchedById = new Map(scoped.map(trade => [trade.trade_id, trade]));
    return scopedRecent.slice(0, snapshot.stats.total_trades).map(trade => {
      const other = fetchedById.get(trade.trade_id);
      return other && trade.pnl_verified !== other.pnl_verified ? (trade.pnl_verified ? trade : other) : trade;
    });
  }
  const merged = new Map<string, Trade>();
  const [primary, secondary] = fetchedAt >= snapshotAt ? [scoped, scopedRecent] : [scopedRecent, scoped];
  for (const trade of primary) merged.set(trade.trade_id, trade);
  for (const trade of secondary) {
    const existing = merged.get(trade.trade_id);
    merged.set(trade.trade_id, existing ? (existing.pnl_verified !== trade.pnl_verified ? (existing.pnl_verified ? existing : trade) : existing) : trade);
  }
  const entries = [...merged.values()].map(trade => {
    const ts = Date.parse(trade.timestamp);
    return { trade, ts, valid: Number.isFinite(ts) };
  });
  entries.sort((a, b) => (a.valid !== b.valid ? (b.valid ? 1 : -1) : a.valid ? b.ts - a.ts : 0) || b.trade.trade_id.localeCompare(a.trade.trade_id));
  const sorted = entries.map(entry => entry.trade);
  return fetchedAt >= snapshotAt ? sorted : sorted.slice(0, Math.max(snapshot.stats.total_trades, scopedRecent.length));
}

export function resolveLogs(snapshot: Snapshot | undefined, fetched: Log[] | undefined, isError: boolean, fetchedAt: number, snapshotAt: number): Log[] {
  const recent = snapshot?.recent_logs ?? [];
  if (!snapshot || isError || !Array.isArray(fetched) || !fetchedAt) return recent;
  if (!fetched.length) return snapshotAt > fetchedAt ? recent : fetched;
  if (!recent.length) return fetched;
  const head = fetched[0];
  const overlap = recent.findIndex(item => item.timestamp === head.timestamp && item.level === head.level && item.message === head.message);
  if (overlap > 0) return [...recent.slice(0, overlap), ...fetched].slice(0, 250);
  if (overlap === 0) return fetched;
  const tailTs = Date.parse(recent[recent.length - 1].timestamp), headTs = Date.parse(head.timestamp);
  if (fetchedAt >= snapshotAt ? tailTs > headTs : tailTs >= headTs) return [...recent, ...fetched].slice(0, 250);
  return fetchedAt >= snapshotAt || fetched.length >= recent.length ? fetched : recent;
}
function usePairTabHistory(pair: Pair | undefined, tab: (typeof detailTabs)[number], snapshot: Snapshot | undefined, snapshotUpdatedAt = 0) {
  const activeMode = snapshot?.mode ?? pair?.mode;
  const cacheKey = pair ? strategyKey(pair) : undefined;
  const tradesQuery = useQuery({
    queryKey: ['snapshot', cacheKey, pair?.scoped, 'trades', activeMode],
    queryFn: ({ signal }) => { if (!pair) throw new Error('该交易对不存在或已移除'); return api<Trade[]>(pairPath(pair, 'trades'), { signal }); },
    enabled: !!pair && tab === 'trades',
    refetchInterval: 5_000,
  });
  const logsQuery = useQuery({
    queryKey: ['snapshot', cacheKey, pair?.scoped, 'logs', activeMode],
    queryFn: ({ signal }) => { if (!pair) throw new Error('该交易对不存在或已移除'); return api<Log[]>(pairPath(pair, 'logs'), { signal }); },
    enabled: !!pair && tab === 'logs',
    refetchInterval: 5_000,
  });
  const tradesCacheRef = useRef<{
    symbol: string | undefined;
    mode: Snapshot['mode'] | undefined;
    totalTrades: number | undefined;
    recentTrades: Trade[] | undefined;
    fetched: Trade[] | undefined;
    isError: boolean;
    fetchedAt: number;
    fetchOrder: number;
    result: Trade[];
  } | null>(null);
  const logsCacheRef = useRef<{
    hasSnapshot: boolean;
    recentLogs: Log[] | undefined;
    fetched: Log[] | undefined;
    isError: boolean;
    fetchedAt: number;
    fetchOrder: number;
    result: Log[];
  } | null>(null);
  let trades: Trade[];
  if (tab !== 'trades') {
    trades = EMPTY_TRADES;
  } else {
    const fetchOrder = tradesQuery.dataUpdatedAt > snapshotUpdatedAt ? 1 : snapshotUpdatedAt > tradesQuery.dataUpdatedAt ? -1 : 0;
    const recentTrades = snapshot?.recent_trades;
    const cached = tradesCacheRef.current;
    if (
      cached
      && cached.symbol === snapshot?.symbol
      && cached.mode === snapshot?.mode
      && cached.totalTrades === snapshot?.stats.total_trades
      && cached.fetched === tradesQuery.data
      && cached.isError === tradesQuery.isError
      && cached.fetchedAt === tradesQuery.dataUpdatedAt
      && cached.fetchOrder === fetchOrder
      && (cached.recentTrades === undefined) === (recentTrades === undefined)
      && sameTrades(cached.recentTrades ?? EMPTY_TRADES, recentTrades ?? EMPTY_TRADES)
    ) {
      trades = cached.result;
    } else {
      trades = resolveTrades(snapshot, tradesQuery.data, tradesQuery.isError, tradesQuery.dataUpdatedAt, snapshotUpdatedAt);
      tradesCacheRef.current = {
        symbol: snapshot?.symbol,
        mode: snapshot?.mode,
        totalTrades: snapshot?.stats.total_trades,
        recentTrades,
        fetched: tradesQuery.data,
        isError: tradesQuery.isError,
        fetchedAt: tradesQuery.dataUpdatedAt,
        fetchOrder,
        result: trades,
      };
    }
  }
  let logs: Log[];
  if (tab !== 'logs') {
    logs = EMPTY_LOGS;
  } else {
    const fetchOrder = logsQuery.dataUpdatedAt > snapshotUpdatedAt ? 1 : snapshotUpdatedAt > logsQuery.dataUpdatedAt ? -1 : 0;
    const hasSnapshot = Boolean(snapshot);
    const recentLogs = snapshot?.recent_logs;
    const cached = logsCacheRef.current;
    if (
      cached
      && cached.hasSnapshot === hasSnapshot
      && cached.fetched === logsQuery.data
      && cached.isError === logsQuery.isError
      && cached.fetchedAt === logsQuery.dataUpdatedAt
      && cached.fetchOrder === fetchOrder
      && (cached.recentLogs === undefined) === (recentLogs === undefined)
      && sameLogs(cached.recentLogs ?? EMPTY_LOGS, recentLogs ?? EMPTY_LOGS)
    ) {
      logs = cached.result;
    } else {
      logs = resolveLogs(snapshot, logsQuery.data, logsQuery.isError, logsQuery.dataUpdatedAt, snapshotUpdatedAt);
      logsCacheRef.current = {
        hasSnapshot,
        recentLogs,
        fetched: logsQuery.data,
        isError: logsQuery.isError,
        fetchedAt: logsQuery.dataUpdatedAt,
        fetchOrder,
        result: logs,
      };
    }
  }
  return { trades, logs };
}

const sameScope = (a?: string, b?: string) => (a ?? '') === (b ?? '');

function buildDetailAccountEntries(s: Snapshot | undefined, pair: Pair | undefined, liveAccounts: AccountObservation[], pairs: Pair[] | undefined, dataUpdatedAt: number, snapshotStale: boolean): AccountObservation[] {
  if (!s || !pair) return [];
  const receivedAtMs = dataUpdatedAt > 0 ? dataUpdatedAt : undefined;
  const parsedGeneratedAt = s.generated_at ? Date.parse(s.generated_at) : NaN;
  const skewRef = liveAccounts.find(entry => entry.generated_at_ms !== undefined && entry.received_at_ms !== undefined);
  const generatedAtMs = Number.isFinite(parsedGeneratedAt)
    ? parsedGeneratedAt
    : receivedAtMs !== undefined && skewRef
      ? receivedAtMs + (skewRef.generated_at_ms! - skewRef.received_at_ms!)
      : undefined;
  if (snapshotStale) {
    return [{ mode: s.mode, snapshot: s, account_observation_stale: true, generated_at_ms: generatedAtMs, received_at_ms: receivedAtMs }];
  }
  const ownKey = strategyKey(pair);
  const matchesOwn = (entry: AccountObservation) => entry.snapshot.strategy_id ? entry.snapshot.strategy_id === pair.strategy_id : entry.snapshot.symbol === pair.symbol;
  const ownLive = liveAccounts.find(matchesOwn);
  const epochAligned = !ownLive || (ownLive.mode === s.mode && sameScope(ownLive.snapshot.account_scope, s.account_scope));
  const siblings = epochAligned
    ? liveAccounts.filter(entry => !matchesOwn(entry) && entry.mode === s.mode && sameScope(entry.snapshot.account_scope, s.account_scope))
    : [];
  const targetAsset = s.account.asset || quoteAsset(pair.symbol);
  const siblingKeys = new Set(siblings.map(entry => entry.snapshot.strategy_id || entry.snapshot.symbol));
  const pairsEpochStale = pair.mode !== s.mode || (pair.account_scope !== undefined && !sameScope(pair.account_scope, s.account_scope));
  const missingPaperSibling = s.mode === 'PAPER' && (pairsEpochStale || Boolean(pairs?.some(p =>
    strategyKey(p) !== ownKey
    && p.mode === 'PAPER'
    && quoteAsset(p.symbol) === targetAsset
    && (p.account_scope === undefined || sameScope(p.account_scope, s.account_scope))
    && !siblingKeys.has(strategyKey(p)),
  )));
  return [...siblings, { snapshot: s, mode: s.mode, account_observation_stale: missingPaperSibling, generated_at_ms: generatedAtMs, received_at_ms: receivedAtMs }];
}

export default function PairDetail() {
  const { id, symbol: routeSymbol } = useParams(), navigate = useNavigate(), liveAccounts = useContext(AccountsContext);
  const param = id ?? routeSymbol;
  const pairs = usePairs(), pair = pairs.data?.find(p => (p.strategy_id && p.strategy_id === param) || p.symbol === param);
  const symbol = pair?.symbol ?? param, key = pair ? strategyKey(pair) : (param ?? '');
  const query = usePairSnapshot(pair), controls = useControls(key);
  const s = query.data, asset = quoteAsset(symbol ?? '', s?.account.asset), stale = query.stale || !!query.error;
  const dayNow = useBeijingDay(s?.generated_at, query.dataUpdatedAt);
  const [tab, setTab] = useUrlParam('tab', 'monitor', detailTabs);
  const { trades, logs } = usePairTabHistory(pair, tab, s, query.dataUpdatedAt);
  const accountEntries = useMemo(() => buildDetailAccountEntries(s, pair, liveAccounts, pairs.data, query.dataUpdatedAt, stale), [s, pair, liveAccounts, pairs.data, query.dataUpdatedAt, stale]);
  const groups = useAccountGroups(accountEntries, !!s && !!pair);
  const account = s ? groups.find(g => g.mode === s.mode && g.asset === (s.account.asset || asset) && sameScope(g.account_scope, s.account_scope)) : undefined;
  const today = useMemo(() => s ? todayTradeCounts(s, dayNow) : null, [s, dayNow]);
  useDocumentTitle(`${positivePrice(s?.ticker.mark_price)} | ${today?.buy ?? '--'}B | ${today?.sell ?? '--'}S`);
  const todayPnl = today && s?.hourly_trade_stats && s.hourly_trade_stats.pending_pnl_count === 0 ? s.hourly_trade_stats.realized_pnl : null;
  const rawNonQuoteTrades = s?.stats.non_quote_commission_trades;
  const invalidNonQuoteTrades = rawNonQuoteTrades !== undefined && (!Number.isInteger(rawNonQuoteTrades) || rawNonQuoteTrades < 0);
  const nonQuoteCommissionTrades = !invalidNonQuoteTrades && (rawNonQuoteTrades ?? 0) > 0 ? rawNonQuoteTrades! : 0;
  const netPnl = s?.stats.pending_pnl_trades === 0 && !invalidNonQuoteTrades && nonQuoteCommissionTrades === 0
    ? subSignedDecimals(s.stats.total_realized_pnl, s.stats.total_commission)
    : null;
  const netPnlText = s?.stats.pending_pnl_trades === 0 && nonQuoteCommissionTrades > 0
    ? '含非计价币手续费'
    : `扣费后 ${number(netPnl)}`;
  const currentPair = pair && s ? {
    ...pair,
    ...(s.strategy_id !== undefined && { strategy_id: s.strategy_id }),
    ...(s.strategy_type !== undefined && { strategy_type: s.strategy_type }),
    ...(s.strategy_name !== undefined && { strategy_name: s.strategy_name }),
    status: s.status,
    grid_config: s.grid_config,
    ...(s.martingale_config !== undefined && { martingale_config: s.martingale_config }),
    ...(s.trend_config !== undefined && { trend_config: s.trend_config }),
    mode: s.mode,
    ...(s.account_scope !== undefined && { account_scope: s.account_scope }),
  } : pair;
  const strategyType = currentPair?.strategy_type ?? s?.strategy_type;
  const strategyName = currentPair?.strategy_name ?? s?.strategy_name;
  const tState = s?.trend_state;
  const tConfig = s?.trend_config;
  const activeDirection = (
    strategyType === 'martingale'
      ? (s?.martingale_config?.direction ?? currentPair?.martingale_config?.direction)
      : strategyType === 'trend'
        ? (tConfig?.direction ?? currentPair?.trend_config?.direction)
        : undefined
  ) ?? currentPair?.grid_config.direction ?? 'LONG';
  const mState = s?.martingale_state;
  const mConfig = s?.martingale_config;
  const safetyPct = mState && mState.max_safety_orders > 0
    ? Math.round((mState.filled_safety_orders / mState.max_safety_orders) * 100)
    : 0;
  return <div>
    <PageBreadcrumb items={[{ label: '策略总览', to: '/' }, { label: symbol ?? '策略详情' }]} />
    <PageTitle title={symbol ?? '策略详情'} description={strategyName ? `${strategyName} · 行情、策略状态与成交，随策略实时更新` : '行情、策略状态与成交，随策略实时更新'}
      extra={<div className="detail-actions">{currentPair && <PairControls pair={currentPair} stale={stale} />}<Button icon={<SettingOutlined />} disabled={!symbol} onClick={() => { if (pair) navigate(strategyRoute(pair, true)); else if (symbol) navigate(pairRoute(symbol, true)); }}>策略参数</Button></div>} />
    <ErrorNotice error={pairs.error || query.error} retry={() => { if (pairs.error) void pairs.refetch(); if (pair) void query.refetch(); }} />
    {pairs.data && !pair && !pairs.isFetching && <Alert type="warning" title="该交易对不存在或已移除" />}
    {key && <ControlResultBanner symbol={key} results={controls.results} clearResult={controls.clearResult} variant="alert" />}
    {pair && <div className="detail-status signal-strip"><StrategyTypeTag type={strategyType} /><DirectionTag direction={activeDirection} /><StatusTag status={currentPair!.status} /><ModeTag mode={currentPair!.mode} /><SignalChip tier={query.live ? 'calm' : 'yellow'}>{query.live ? '实时连接' : 'HTTP 自动刷新'}</SignalChip><span className="muted freshness" title={query.dataUpdatedAt > 0 && isValidEpochMs(query.dataUpdatedAt) ? `最近同步 ${beijingClockFormat.format(query.dataUpdatedAt)}` : undefined}>{query.dataUpdatedAt ? <FreshnessText updatedAt={query.dataUpdatedAt} prefix="更新于 " /> : '等待首次快照'}</span></div>}
    {stale && !query.error && s && <Alert type="warning" showIcon title="快照暂未更新，数值可能已过期；仍可撤单并暂停。" />}
    {!s && (pairs.isPending || (!pair && pairs.isFetching) || (pair && query.isPending)) && <DetailLoading />}
    {s && <>
      <Row gutter={[16, 16]} className={`metric-row${stale ? ' is-stale' : ''}`}>
        <Col xs={12} xl={6} className="metric-col"><Card><Statistic title={`标记价格 / ${asset}`} value={positivePrice(s.ticker.mark_price)} /><div className="muted">最新成交 {positivePrice(s.ticker.last_price)}</div></Card></Col>
        <Col xs={12} xl={6} className="metric-col"><Card><Statistic title={`已实现盈亏 / ${asset}`} value={s.stats.total_realized_pnl} formatter={() => <Pnl value={s.stats.total_realized_pnl} />} /><div className="muted">{netPnlText}</div></Card></Col>
        <Col xs={12} xl={6} className="metric-col"><Card><Statistic title={`持仓未实现 / ${asset}`} value={s.position.unrealized_pnl} formatter={() => <Pnl value={s.position.unrealized_pnl} />} /><div className="muted">持仓数量 {quantity(s.position.size)}</div></Card></Col>
        <Col xs={12} xl={6} className="metric-col"><Card><Statistic title={`账户权益 / ${account?.asset || asset}`} value={account?.equityText ?? account?.equity ?? '--'} formatter={() => number(account?.equityText ?? account?.equity)} /><div className="muted">{cnyText(account?.cnyText ?? account?.cny)} · 可用 {number(account?.availableText ?? account?.available)}</div></Card></Col>
      </Row>
      <Tabs className="detail-tabs" destroyOnHidden activeKey={tab} onChange={key => { const next = detailTabs.find(t => t === key); if (next) setTab(next); }} items={[
        { key: 'monitor', label: '实时监控', children: tab === 'monitor' ? <>
          <Row gutter={[20, 20]}><Col xs={24} xl={14}><Card title="今日成交"><div className="today-trade-summary" aria-label="今日成交汇总">
            <div><span>成交总数</span><strong>{today ? today.buy + today.sell : '--'} <small>笔</small></strong></div>
            <div><span>买入</span><strong>{today?.buy ?? '--'} <small>笔</small></strong></div>
            <div><span>卖出</span><strong>{today?.sell ?? '--'} <small>笔</small></strong></div>
            <div><span>已实现盈亏 / {asset}</span><strong><Pnl value={todayPnl} compact /></strong>{today && s.hourly_trade_stats!.pending_pnl_count > 0 && <small className="pending-pnl-warn">盈亏待同步</small>}</div>
          </div><HourlyChart snapshot={s} receivedAt={query.dataUpdatedAt} /></Card></Col>
            <Col xs={24} xl={10}>
              {strategyType === 'martingale' ? (
                mState ? (
                  <Card
                    title={`马丁轮次进度 · #${mState.round_id}`}
                    extra={<Tag color={mState.phase === 'trailing_take_profit' ? 'gold' : mState.phase === 'active_round' ? 'green' : 'blue'}>{martingalePhaseLabel[mState.phase] ?? mState.phase}</Tag>}
                  >
                    {mState.pending_next_round_config && (
                      <Alert type="info" showIcon style={{ marginBottom: 12 }} title="已保存新梯队配置，将在本轮平仓后、下一轮开启时生效" />
                    )}
                    <div className="martingale-progress-block">
                      <div className="martingale-progress-head">
                        <span>安全单成交进度</span>
                        <strong>{mState.filled_safety_orders} / {mState.max_safety_orders}</strong>
                      </div>
                      <Progress percent={safetyPct} showInfo={false} status={mState.phase === 'trailing_take_profit' ? 'active' : 'normal'} />
                    </div>
                    <Descriptions size="small" column={2} items={[
                      { key: 'base_price', label: '首单成交价', children: mState.base_entry_price ? positivePrice(mState.base_entry_price) : '--' },
                      { key: 'avg_price', label: '轮次均价', children: mState.avg_entry_price ? positivePrice(mState.avg_entry_price) : '--' },
                      { key: 'tp_price', label: '止盈目标价', children: mState.take_profit_price ? positivePrice(mState.take_profit_price) : '--' },
                      { key: 'sl_price', label: '硬止损价', children: mState.stop_loss_price ? `${positivePrice(mState.stop_loss_price)}${mState.stop_order_algo_id ? ` (Algo #${mState.stop_order_algo_id})` : ''}` : '未启用' },
                      ...(mState.trailing_peak_price ? [{ key: 'trailing', label: '追踪峰值价', children: positivePrice(mState.trailing_peak_price) }] : []),
                      ...(mConfig?.entry_rsi ? [{ key: 'rsi', label: `RSI(${mConfig.entry_rsi.interval}/${mConfig.entry_rsi.period})`, children: mState.last_rsi ? `${trimFractionZeros(mState.last_rsi)} (阈值 ${mConfig.direction === 'LONG' ? '≤' : '≥'} ${trimFractionZeros(mConfig.entry_rsi.threshold)})` : '等待K线' }] : []),
                      ...(mConfig?.trend_ema_filter ? [{ key: 'trend_ema', label: `趋势 EMA(${mConfig.trend_ema_filter.interval}/${mConfig.trend_ema_filter.period})`, children: mState.last_trend_ema ? positivePrice(mState.last_trend_ema) : '等待K线' }] : []),
                      ...((mConfig?.stop_loss_cooldown_bars ?? 0) > 0 || (mState.cooldown_remaining_bars ?? 0) > 0 ? [{ key: 'sl_cooldown', label: '止损冷却剩余', children: `${mState.cooldown_remaining_bars ?? 0} 根 K 线` }] : []),
                    ]} />
                  </Card>
                ) : (
                  <Card title="马丁轮次进度">
                    <p className="muted">等待马丁策略状态初始化…</p>
                  </Card>
                )
              ) : strategyType === 'trend' ? (
                tState ? (
                  <Card
                    title={`CTA 趋势状态 · ${trendTemplateLabel(tConfig?.template.template)}${tConfig ? ` (${tConfig.kline_interval})` : ''}`}
                    extra={<Tag color={tState.position_state === 'long' ? 'green' : tState.position_state === 'short' ? 'orange' : 'blue'}>{trendPositionStateLabel[tState.position_state] ?? tState.position_state}</Tag>}
                  >
                    {tState.awaiting_post_resume_bar && (
                      <Alert type="warning" showIcon style={{ marginBottom: 12 }} title="防追高冷却中：等待恢复后首根 K 线收线确认后再评估新开仓信号" />
                    )}
                    {tState.last_signal && (
                      <Alert type="info" showIcon style={{ marginBottom: 12 }} title={`最近信号：${tState.last_signal}`} />
                    )}
                    <Descriptions size="small" column={2} items={[
                      { key: 'entry_price', label: '入场均价', children: tState.entry_price ? positivePrice(tState.entry_price) : '--' },
                      { key: 'stop_loss', label: '初始硬止损', children: tState.stop_loss_price ? `${positivePrice(tState.stop_loss_price)}${tState.stop_order_algo_id ? ` (Algo #${tState.stop_order_algo_id})` : ''}` : '未设置' },
                      { key: 'trailing_sl', label: '移动止损价', children: tState.trailing_stop_price ? positivePrice(tState.trailing_stop_price) : '未激活' },
                      { key: 'extreme', label: '浮盈极值价', children: tState.trailing_extreme_price ? positivePrice(tState.trailing_extreme_price) : '--' },
                      { key: 'atr', label: '最新 ATR', children: tState.latest_atr ? trimFractionZeros(tState.latest_atr) : '--' },
                      ...(tConfig?.adx_filter || tState.latest_adx ? [{ key: 'adx', label: tConfig?.adx_filter ? `ADX(${tConfig.adx_filter.period}) 强度` : '最新 ADX', children: tState.latest_adx ? `${trimFractionZeros(tState.latest_adx)}${tConfig?.adx_filter ? ` (阈值 ≥ ${trimFractionZeros(tConfig.adx_filter.min_adx)})` : ''}` : '等待K线' }] : []),
                      { key: 'cooldown', label: '信号冷却剩余', children: `${tState.cooldown_remaining} 根 K 线` },
                      ...(tState.latest_donchian_high || tState.latest_donchian_low ? [{ key: 'donchian', label: '唐奇安上下轨', children: `${tState.latest_donchian_high ? positivePrice(tState.latest_donchian_high) : '--'} / ${tState.latest_donchian_low ? positivePrice(tState.latest_donchian_low) : '--'}` }] : []),
                      ...(tState.latest_fast_ema || tState.latest_slow_ema ? [{ key: 'ema', label: '快 / 慢 EMA', children: `${tState.latest_fast_ema ? positivePrice(tState.latest_fast_ema) : '--'} / ${tState.latest_slow_ema ? positivePrice(tState.latest_slow_ema) : '--'}` }] : []),
                      ...(tState.latest_supertrend ? [{ key: 'st', label: 'Supertrend', children: `${positivePrice(tState.latest_supertrend)} (${tState.latest_supertrend_dir ?? '--'})` }] : []),
                    ]} />
                  </Card>
                ) : (
                  <Card title={`CTA 趋势状态${tConfig ? ` · ${trendTemplateLabel(tConfig.template.template)} (${tConfig.kline_interval})` : ''}`}>
                    <p className="muted">等待 CTA 趋势策略状态初始化…</p>
                  </Card>
                )
              ) : (
                <Card title="实时网格深度" extra={<span className="muted">价格 / {asset} · 数量</span>}><DepthChart snapshot={s} /></Card>
              )}
            </Col></Row>
          <Card title="仓位与策略明细" className="detail-card"><Descriptions column={{ xs: 1, sm: 2, lg: 3 }} items={[
            { key: 'direction', label: '方向', children: <DirectionText direction={strategyType === 'martingale' && mConfig ? mConfig.direction : strategyType === 'trend' && tConfig ? tConfig.direction : s.grid_config.direction} /> },
            { key: 'entry', label: '持仓均价', children: entryPriceText(s.position) },
            { key: 'liquidation', label: '预估强平价', children: positivePrice(s.position.liquidation_price) },
            { key: 'leverage', label: '杠杆', children: `${s.position.leverage}×` },
            ...(strategyType === 'martingale' && mConfig ? [
              { key: 'base_order', label: '首单 / 安全单', children: `${trimFractionZeros(mConfig.base_order_usdc)} / ${trimFractionZeros(mConfig.safety_order_usdc)} ${asset}` },
              { key: 'ladder', label: '梯队规则', children: `${trimFractionZeros(mConfig.price_deviation_pct)}% · ${trimFractionZeros(mConfig.step_scale)}x 间距 / ${trimFractionZeros(mConfig.volume_scale)}x 金额` },
            ] : strategyType === 'trend' && tConfig ? [
              { key: 'template', label: '趋势模板 / 周期', children: `${trendTemplateLabel(tConfig.template.template)} (${tConfig.kline_interval})` },
              { key: 'sizing', label: '单笔定仓规则', children: tConfig.sizing.mode === 'fixed_notional' ? `固定 ${trimFractionZeros(tConfig.sizing.order_usdc)} ${asset}` : `ATR 风险 ${trimFractionZeros(tConfig.sizing.risk_usdc)} ${asset} (上限 ${trimFractionZeros(tConfig.sizing.max_position_usdc)})` },
            ] : [
              { key: 'interval', label: '网格间距', children: `${trimFractionZeros(s.grid_config.grid_interval)} ${asset}` },
              { key: 'amount', label: '每格金额', children: `${trimFractionZeros(s.grid_config.order_amount_usdc)} ${asset}` },
            ]),
            { key: 'commission', label: '累计手续费', children: nonQuoteCommissionTrades > 0 ? `${number(s.stats.total_commission, 4)} ${asset}（另 ${nonQuoteCommissionTrades} 笔其他币种）` : number(s.stats.total_commission, 4) },
            { key: 'cycles', label: strategyType === 'martingale' ? '完成轮次' : strategyType === 'trend' ? '完成回合' : '历史配对循环', children: s.stats.completed_cycles },
            { key: 'trades', label: '累计成交', children: s.stats.total_trades },
            { key: 'pending', label: '待核实盈亏', children: s.stats.pending_pnl_trades > 0 ? <span className="pending-pnl-warn">{s.stats.pending_pnl_trades} 笔</span> : `${s.stats.pending_pnl_trades} 笔` },
            { key: 'volume', label: '累计成交额', children: `${number(s.stats.total_volume_usdc)} ${asset}` },
            { key: 'available', label: '可用比例（按钱包余额）', children: ratioText(account?.ratio) },
          ]} /></Card>
        </> : null },
        { key: 'orders', label: `挂单 (${s.active_orders.length})`, children: tab === 'orders' ? <Card><LazyTabTable label="挂单列表" activeTab={tab}><OrdersTable key={key} orders={s.active_orders} mark={s.ticker.mark_price} /></LazyTabTable></Card> : null },
        { key: 'trades', label: '成交历史', children: tab === 'trades' ? <Card title="最近成交" extra={pair ? <HistoryActions key={key} symbol={pair.symbol} strategyId={pair.strategy_id} cacheKey={key} /> : null}><Alert type="info" title={`此处展示当前模式的最近成交；导出和清理作用于 ${symbol ?? ''} 的全部模式。`} /><LazyTabTable label="成交历史" activeTab={tab}><TradesTable key={key} trades={trades} /></LazyTabTable></Card> : null },
        { key: 'logs', label: '运行日志', children: tab === 'logs' ? <Card><LazyTabTable label="运行日志" activeTab={tab}><LogsTable key={key} logs={logs} /></LazyTabTable></Card> : null },
      ]} />
    </>}
  </div>;
}
