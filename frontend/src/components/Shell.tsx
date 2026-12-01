import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link, Outlet, useBlocker, useLocation } from 'react-router-dom';
import { App, Button, Drawer } from 'antd';
import { AppstoreOutlined, ArrowDownOutlined, ArrowUpOutlined, ExperimentOutlined, LineChartOutlined, LogoutOutlined, MenuOutlined, PlusOutlined, SearchOutlined, SettingOutlined, SwapOutlined } from '@ant-design/icons';
import { activeDirection, strategyKey, strategyRoute } from '../lib/api';
import { useAsyncLock } from '../lib/asyncGuard';
import { useConfirmDialog } from '../lib/confirmDialog';
import { useLiveAccounts, usePairs } from '../lib/queries';
import { AccountsContext, EditContext, useSession, type RouteLeaveListener } from '../lib/session';
import { compactNumber, directionLabel, modeLabel, ratioText, statusLabel } from '../lib/format';
import { PAIRS_STALE_MS } from '../lib/portfolio';
import type { AccountObservation, Mode, Pair } from '../lib/types';
import { useAccountGroups, useExpired } from '../lib/useNow';
import { ControlProvider } from './Controls';
import { PaletteHost, routeSymbol } from './CommandPalette';
import { ThemeSegmented } from './ThemeSwitch';
import { defaultTitle, useDocumentTitle } from '../lib/documentTitle';
import { ModeTag } from './Common';

function ShellTitle({ accounts, alert, active }: { accounts: AccountObservation[]; alert: boolean; active: boolean }) {
  const groups = useAccountGroups(accounts, active);
  const groupLabels = useMemo(() => {
    const assetCounts = new Map<string, number>(), keyCounts = new Map<string, number>(), keySeen = new Map<string, number>();
    for (const group of groups) {
      assetCounts.set(group.asset, (assetCounts.get(group.asset) ?? 0) + 1);
      keyCounts.set(group.key, (keyCounts.get(group.key) ?? 0) + 1);
    }
    return groups.map(group => {
      const dupAsset = (assetCounts.get(group.asset) ?? 0) > 1;
      if (!dupAsset) return group.asset;
      const idx = (keySeen.get(group.key) ?? 0) + 1;
      keySeen.set(group.key, idx);
      const suffix = (keyCounts.get(group.key) ?? 0) > 1 ? ` #${idx}` : '';
      return `${modeLabel[group.mode]}${suffix} ${group.asset}`;
    });
  }, [groups]);
  const title = !groups.length
    ? defaultTitle
    : groups.length === 1
      ? `${compactNumber(groups[0].equityText ?? groups[0].equity)} | ${ratioText(groups[0].ratio, true)}`
      : groups.map((group, idx) => `${groupLabels[idx]} ${compactNumber(group.equityText ?? group.equity)} | ${ratioText(group.ratio, true)}`).join(' / ');
  useDocumentTitle(active ? `${alert ? '[!] ' : ''}${title}` : null);
  return null;
}

const samePairEpoch = (pair: Pair, observation: AccountObservation) =>
  observation.mode === pair.mode
  && (pair.account_scope === undefined || observation.snapshot.account_scope === undefined || pair.account_scope === observation.snapshot.account_scope);

function useLivePairStatuses(pairsData: Pair[] | undefined, accounts: AccountObservation[], pairsUpdatedAt = 0) {
  const accountPairs = useMemo(() => new Map(accounts.map(entry => [entry.snapshot.strategy_id || entry.snapshot.symbol, entry])), [accounts]);
  const pairCache = useRef<{ overrides: WeakMap<Pair, Pair>; current?: Pair[] }>({ overrides: new WeakMap() });
  const currentPairs = useMemo(() => {
    if (!pairsData) return undefined;
    let changed = false;
    const mapped = pairsData.map(pair => {
      const observation = accountPairs.get(strategyKey(pair)) ?? accountPairs.get(pair.symbol);
      if (observation && samePairEpoch(pair, observation) && !observation.account_observation_stale && (observation.received_at_ms === undefined || observation.received_at_ms >= pairsUpdatedAt) && observation.snapshot.status !== pair.status) {
        changed = true;
        const cached = pairCache.current.overrides.get(pair);
        if (cached?.status === observation.snapshot.status) return cached;
        const updated = { ...pair, status: observation.snapshot.status };
        pairCache.current.overrides.set(pair, updated);
        return updated;
      }
      return pair;
    });
    const previous = pairCache.current.current;
    const result = !changed ? pairsData : previous?.length === mapped.length && mapped.every((pair, index) => pair === previous[index]) ? previous : mapped;
    pairCache.current.current = result;
    return result;
  }, [pairsData, accountPairs, pairsUpdatedAt]);
  const mixedAccountScopes = useMemo(() => {
    const scopesByMode = new Map<Mode, string>();
    for (const entry of accounts) {
      const scope = entry.snapshot.account_scope;
      if (scope === undefined) continue;
      const prev = scopesByMode.get(entry.mode);
      if (prev === undefined) scopesByMode.set(entry.mode, scope);
      else if (prev !== scope) return true;
    }
    return false;
  }, [accounts]);
  const pairModeChanged = useMemo(() => mixedAccountScopes || Boolean(pairsData?.some(pair => {
    const observation = accountPairs.get(strategyKey(pair)) ?? accountPairs.get(pair.symbol);
    return observation && !samePairEpoch(pair, observation);
  })), [pairsData, accountPairs, mixedAccountScopes]);
  const mode = useMemo<Mode | undefined>(() => {
    const pairModes = currentPairs?.map(pair => (accountPairs.get(strategyKey(pair)) ?? accountPairs.get(pair.symbol))?.mode ?? pair.mode) ?? [];
    const observed = accounts.length ? [...accounts.map(entry => entry.mode), ...pairModes] : pairModes;
    if (!observed.length) return undefined;
    if (observed.includes('LIVE')) return 'LIVE';
    if (observed.includes('UNKNOWN')) return 'UNKNOWN';
    return 'PAPER';
  }, [accounts, accountPairs, currentPairs]);
  return { currentPairs, pairModeChanged, mixedAccountScopes, mode };
}

const settingsTab = (loc: { pathname: string; search: string }) => loc.pathname === '/settings' ? (new URLSearchParams(loc.search).get('tab') || 'global') : null;

function useDirtyNavigationBlocker(dirty: boolean, saving: boolean, setDirty: (value: boolean) => void, onRouteLeave: RouteLeaveListener) {
  const { confirm: confirmBlocker, destroyAll: destroyBlocker } = useConfirmDialog();
  const blocker = useBlocker(({ currentLocation, nextLocation }) => {
    const blocked = (dirty || saving) && (currentLocation.pathname !== nextLocation.pathname || settingsTab(currentLocation) !== settingsTab(nextLocation));
    if (!blocked && currentLocation.pathname !== nextLocation.pathname) {
      onRouteLeave(nextLocation.pathname);
    }
    return blocked;
  });
  useEffect(() => {
    if (blocker.state !== 'blocked') return;
    if (saving) { blocker.reset(); return; }
    let active = true;
    void (async () => {
      const confirmed = await confirmBlocker({ title: '放弃未保存的修改？', content: '当前表单的修改尚未保存。', okText: '放弃修改', cancelText: '继续编辑' });
      if (!active) return;
      if (confirmed) {
        setDirty(false);
        if (blocker.location) onRouteLeave(blocker.location.pathname);
        blocker.proceed();
      } else {
        blocker.reset();
      }
    })();
    return () => { active = false; destroyBlocker(); };
  }, [blocker, saving, setDirty, onRouteLeave, confirmBlocker, destroyBlocker]);
  useEffect(() => {
    if (!dirty && !saving) return;
    const beforeUnload = (e: BeforeUnloadEvent) => { e.preventDefault(); e.returnValue = ''; };
    window.addEventListener('beforeunload', beforeUnload);
    return () => window.removeEventListener('beforeunload', beforeUnload);
  }, [dirty, saving]);
}

export default function Shell() {
  const location = useLocation(), pairs = usePairs(), liveAccounts = useLiveAccounts();
  const accounts = liveAccounts.accounts;
  const { currentPairs, pairModeChanged, mixedAccountScopes, mode } = useLivePairStatuses(pairs.data, accounts, pairs.dataUpdatedAt);
  const [dirty, setDirty] = useState(false), [saving, setSaving] = useState(false);
  const savingRef = useRef(false);
  savingRef.current = saving;
  const updateSaving = useCallback((value: boolean) => { savingRef.current = value; setSaving(value); }, []);
  const routeLeaveListeners = useRef(new Set<RouteLeaveListener>());
  const notifyRouteLeave = useCallback((nextPathname: string) => {
    for (const listener of routeLeaveListeners.current) listener(nextPathname);
  }, []);
  const subscribeRouteLeave = useCallback((listener: RouteLeaveListener) => {
    routeLeaveListeners.current.add(listener);
    return () => { routeLeaveListeners.current.delete(listener); };
  }, []);
  useDirtyNavigationBlocker(dirty, saving, setDirty, notifyRouteLeave);
  const context = useMemo(() => ({ dirty, setDirty, saving, setSaving: updateSaving, subscribeRouteLeave }), [dirty, saving, updateSaving, subscribeRouteLeave]);
  const runLogout = useAsyncLock(), { message } = App.useApp(), { confirm: confirmLogout } = useConfirmDialog(), { logout, authEnabled } = useSession();
  const logOut = useCallback(() => runLogout(async () => {
    if (savingRef.current) return;
    if (dirty && !await confirmLogout({ title: '放弃未保存的修改并退出？', okText: '退出', cancelText: '继续编辑' })) return;
    if (savingRef.current) return;
    try { await logout(); } catch { message.error('退出失败，会话可能仍然有效，请重试'); }
  }), [dirty, logout, confirmLogout, message, runLogout]);
  const pairsStale = useExpired(pairs.data ? pairs.dataUpdatedAt + PAIRS_STALE_MS : -Infinity);
  const alert = !!liveAccounts.error || liveAccounts.stale || mixedAccountScopes || accounts.some(entry => entry.account_observation_stale || entry.snapshot.status === 'ERROR');
  const symbol = routeSymbol(location.pathname);
  const [drawer, setDrawer] = useState(false), [palette, setPalette] = useState(false);
  useEffect(() => { setDrawer(false); }, [location.pathname]);
  const page: SidebarProps['page'] = location.pathname.startsWith('/settings')
    ? 'settings'
    : location.pathname.startsWith('/backtest')
      ? 'backtest'
      : location.pathname.startsWith('/pairs/') || location.pathname.startsWith('/strategies/')
        ? 'pair'
        : 'overview';
  const closeDrawer = useCallback(() => setDrawer(false), []);
  const openPalette = useCallback(() => { if (saving) return; setDrawer(false); setPalette(true); }, [saving]);
  const handleLogout = useCallback(() => void logOut(), [logOut]);
  const sidebarProps = { pairs: currentPairs, pending: pairs.isPending, symbol, page, pathname: location.pathname, mode, authEnabled, saving, onNavigate: closeDrawer, onSearch: openPalette, onLogout: handleLogout };
  return <EditContext.Provider value={context}><AccountsContext.Provider value={accounts}><ControlProvider pairs={currentPairs}><div className="app-layout">
    <ShellTitle accounts={accounts} alert={alert} active={page !== 'backtest' && (!symbol || location.pathname.endsWith('/config'))} />
    <a className="skip-link" href="#main">跳到主内容</a>
    <aside className="sidebar"><SidebarBody idPrefix="rail" {...sidebarProps} /></aside>
    <header className="mobilebar">
      <Link className="sidebar-brand" to="/" aria-label="Grid Console 首页"><img className="sidebar-logo" src="/logo.svg" alt="" /><span>Grid Console</span></Link>
      <div className="mobilebar-actions">
        {mode && <ModeTag mode={mode} />}
        <Button type="text" icon={<SearchOutlined />} aria-label="打开命令面板" disabled={saving} onClick={openPalette} />
        <Button type="text" icon={<MenuOutlined />} aria-label="打开主导航" aria-expanded={drawer} onClick={() => setDrawer(true)} />
      </div>
    </header>
    <Drawer open={drawer} onClose={closeDrawer} destroyOnHidden placement="left" size={280} closable={false} className="sidebar-drawer" title={null} styles={{ body: { padding: 0 }, wrapper: { maxWidth: '100vw' } }} aria-label="主导航"><SidebarBody idPrefix="drawer" {...sidebarProps} /></Drawer>
    <main className="content" id="main"><Outlet /></main>
    <nav className="bottombar" aria-label="底部导航">
      <Link to="/" className={`bottombar-item${page === 'overview' ? ' bottombar-item-active' : ''}`} aria-current={page === 'overview' ? 'page' : undefined}><AppstoreOutlined aria-hidden="true" /><span>总览</span></Link>
      <Link to="/backtest" className={`bottombar-item${page === 'backtest' ? ' bottombar-item-active' : ''}`} aria-current={page === 'backtest' ? 'page' : undefined}><ExperimentOutlined aria-hidden="true" /><span>回测</span></Link>
      <button type="button" className={`bottombar-item${page === 'pair' ? ' bottombar-item-active' : ''}`} aria-label="切换或查看交易对" aria-expanded={drawer} onClick={() => setDrawer(open => !open)}><LineChartOutlined aria-hidden="true" /><span>交易对</span></button>
      <Link to="/settings" className={`bottombar-item${page === 'settings' ? ' bottombar-item-active' : ''}`} aria-current={page === 'settings' ? 'page' : undefined}><SettingOutlined aria-hidden="true" /><span>设置</span></Link>
    </nav>
    <PaletteHost open={palette} setOpen={setPalette} pairs={currentPairs} stale={!!pairs.error || !!liveAccounts.error || liveAccounts.stale || !!pairModeChanged || pairsStale} authEnabled={authEnabled} saving={saving} onLogout={logOut} />
  </div></ControlProvider></AccountsContext.Provider></EditContext.Provider>;
}

interface SidebarProps { idPrefix: string; pairs: Pair[] | undefined; pending: boolean; symbol: string | undefined; page: 'overview' | 'backtest' | 'pair' | 'settings'; pathname: string; mode: Mode | undefined; authEnabled: boolean; saving: boolean; onNavigate: () => void; onSearch: () => void; onLogout: () => void }

const SidebarBody = memo(function SidebarBody({ idPrefix, pairs, pending, symbol, page, pathname, mode, authEnabled, saving, onNavigate, onSearch, onLogout }: SidebarProps) {
  const isMac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/i.test((navigator as Navigator & { userAgentData?: { platform?: string } }).userAgentData?.platform ?? navigator.platform);
  const pairsRef = useRef<HTMLElement>(null);
  useEffect(() => {
    const container = pairsRef.current;
    const activeNode = container?.querySelector<HTMLElement>('[aria-current="page"]');
    if (!container || !activeNode || container.scrollHeight <= container.clientHeight) return;
    const top = activeNode.offsetTop, bottom = top + activeNode.offsetHeight;
    if (top < container.scrollTop) container.scrollTop = top;
    else if (bottom > container.scrollTop + container.clientHeight) container.scrollTop = bottom - container.clientHeight;
  }, [symbol, pairs?.length]);
  return <div className="sidebar-inner">
    <Link className="sidebar-brand" to="/" aria-label="Grid Console 首页" onClick={onNavigate}><img className="sidebar-logo" src="/logo.svg" alt="" /><span className="sidebar-brand-name"><strong>Grid Console</strong><small>Binance Futures</small></span></Link>
    <button type="button" className="sidebar-search" disabled={saving} onClick={onSearch} aria-label="打开命令面板"><SearchOutlined aria-hidden="true" /><span>搜索与跳转</span><kbd aria-hidden="true">{isMac ? '⌘K' : 'Ctrl K'}</kbd></button>
    <nav className="sidebar-nav" aria-label="主导航">
      <Link to="/" onClick={onNavigate} className={`sidebar-link${page === 'overview' ? ' sidebar-link-active' : ''}`} aria-current={page === 'overview' ? 'page' : undefined}><AppstoreOutlined aria-hidden="true" />策略总览</Link>
      <Link to="/backtest" onClick={onNavigate} className={`sidebar-link${page === 'backtest' ? ' sidebar-link-active' : ''}`} aria-current={page === 'backtest' ? 'page' : undefined}><ExperimentOutlined aria-hidden="true" />策略回测</Link>
      <Link to="/settings" onClick={onNavigate} className={`sidebar-link${page === 'settings' ? ' sidebar-link-active' : ''}`} aria-current={page === 'settings' ? 'page' : undefined}><SettingOutlined aria-hidden="true" />全局设置</Link>
    </nav>
    <div className="sidebar-section"><span id={`${idPrefix}-pairs-label`}>交易对</span><Link to="/pairs/new" onClick={onNavigate} className="sidebar-add" aria-label="新增交易对" aria-current={pathname === '/pairs/new' || pathname === '/strategies/new' ? 'page' : undefined} title="新增交易对"><PlusOutlined aria-hidden="true" /></Link></div>
    <nav ref={pairsRef} className="sidebar-pairs" aria-labelledby={`${idPrefix}-pairs-label`}>
      {pending && !pairs && [0, 1, 2].map(item => <div className="sidebar-pair-skeleton" key={item} aria-hidden="true" />)}
      {pairs?.map(pair => {
        const dir = activeDirection(pair);
        const dirClass = dir === 'SHORT' ? 'short' : dir === 'BOTH' ? 'both' : 'long';
        const dirIcon = dir === 'SHORT' ? <ArrowDownOutlined /> : dir === 'BOTH' ? <SwapOutlined /> : <ArrowUpOutlined />;
        const typeBadge = pair.strategy_type === 'martingale' ? '马' : pair.strategy_type === 'trend' ? '趋' : null;
        const typeText = pair.strategy_type === 'martingale' ? '马丁' : pair.strategy_type === 'trend' ? '趋势' : '网格';
        const key = strategyKey(pair);
        const exactKeyMatch = Boolean(symbol && pairs.some(item => strategyKey(item) === symbol));
        const active = exactKeyMatch ? key === symbol : Boolean(symbol && pair.symbol === symbol);
        return <Link key={key} to={strategyRoute(pair, pathname.endsWith('/config'))} onClick={onNavigate} className={`sidebar-pair${active ? ' sidebar-pair-active' : ''}`} aria-current={active ? 'page' : undefined} title={`${pair.symbol} · ${typeText} · ${statusLabel[pair.status]} · ${directionLabel(dir)}${pair.strategy_name ? ` · ${pair.strategy_name}` : ''}`}>
          <span className="sidebar-icon-slot" aria-hidden="true"><span className={`status-dot status-dot-${pair.status.toLowerCase()}`} /></span>
          <span className="sidebar-pair-symbol">{pair.symbol}</span>
          {typeBadge && <span className="sidebar-pair-type" aria-hidden="true">{typeBadge}</span>}
          <span className={`sidebar-pair-side ${dirClass}`} aria-hidden="true">{dirIcon}</span>
          <span className="sr-only">{typeText}，{statusLabel[pair.status]}，{directionLabel(dir)}</span>
        </Link>;
      })}
      {pairs && !pairs.length && <p className="sidebar-empty">暂无交易对</p>}
    </nav>
    <div className="sidebar-foot">
      <div className="sidebar-foot-row">{mode ? <ModeTag mode={mode} /> : <span />}<ThemeSegmented /></div>
      <div className="sidebar-foot-row">
        <small>v{import.meta.env.VITE_APP_VERSION}</small>
        {authEnabled && <Button type="text" size="small" icon={<LogoutOutlined />} disabled={saving} onClick={onLogout}>退出</Button>}
      </div>
    </div>
  </div>;
});
