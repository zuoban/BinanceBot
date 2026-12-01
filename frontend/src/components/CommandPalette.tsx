import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useLocation, useNavigate, type NavigateFunction } from 'react-router-dom';
import { Input, Modal } from 'antd';
import type { InputRef } from 'antd';
import { AppstoreOutlined, BulbOutlined, CloseCircleOutlined, EditOutlined, ExperimentOutlined, LineChartOutlined, LogoutOutlined, PauseOutlined, PlayCircleOutlined, PlusOutlined, QuestionCircleOutlined, ReloadOutlined, SearchOutlined, SettingOutlined, StopOutlined, SwapOutlined } from '@ant-design/icons';
import { activeDirection, strategyKey, strategyRoute } from '../lib/api';
import { directionLabel, statusLabel } from '../lib/format';
import { useTheme, type ThemePreference } from '../lib/theme';
import type { Pair } from '../lib/types';
import { useControls } from './Controls';
import { strategyActionGuard } from './StrategyMenu';
import { themeLabels } from './ThemeSwitch';
interface Command {
  key: string;
  label: string;
  group: string;
  hint?: string;
  icon?: React.ReactNode;
  keywords?: string;
  disabled?: boolean;
  run: () => void;
}

function CommandPalette({ open, onClose, commands }: { open: boolean; onClose: () => void; commands: Command[] }) {
  const [query, setQuery] = useState('');
  const [active, setActive] = useState(0);
  const input = useRef<InputRef>(null);
  const list = useRef<HTMLUListElement>(null);
  const results = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return commands.filter(command => !command.disabled && (!needle || (command.group !== '最近使用' && `${command.label} ${command.hint ?? ''} ${command.keywords ?? ''} ${command.group}`.toLowerCase().includes(needle))));
  }, [commands, query]);
  const currentActive = Math.min(active, Math.max(0, results.length - 1));
  useEffect(() => { if (open) { setQuery(''); setActive(0); } }, [open]);
  useEffect(() => { setActive(0); }, [query]);
  useEffect(() => { list.current?.querySelector('[aria-selected="true"]')?.scrollIntoView?.({ block: 'nearest' }); }, [currentActive]);
  const choose = (command: Command | undefined) => {
    if (!command) return;
    onClose();
    command.run();
  };
  const onKeyDown = (event: React.KeyboardEvent) => {
    // Enter that commits an IME candidate must not run a command.
    if (event.nativeEvent.isComposing || event.keyCode === 229) return;
    if (event.key === 'ArrowDown') { event.preventDefault(); setActive(results.length ? (currentActive + 1) % results.length : 0); }
    else if (event.key === 'ArrowUp') { event.preventDefault(); setActive(results.length ? (currentActive - 1 + results.length) % results.length : 0); }
    else if (event.key === 'Home' && results.length) { event.preventDefault(); setActive(0); }
    else if (event.key === 'End' && results.length) { event.preventDefault(); setActive(results.length - 1); }
    else if (event.key === 'Enter') { event.preventDefault(); choose(results[currentActive]); }
  };
  let lastGroup = '';
  return <Modal open={open} aria-label="命令面板" onCancel={onClose} footer={null} closable={false} destroyOnHidden width={560} className="palette" afterOpenChange={visible => { if (visible) input.current?.focus(); }}>
    <div className="palette-search">
      <SearchOutlined aria-hidden="true" />
      <Input ref={input} variant="borderless" aria-label="搜索命令" placeholder="搜索交易对、页面或操作" value={query} onChange={event => setQuery(event.target.value)} onKeyDown={onKeyDown} role="combobox" aria-expanded={results.length > 0} aria-controls="palette-list" aria-activedescendant={results[currentActive] ? `palette-${results[currentActive].key}` : undefined} autoComplete="off" />
      <button type="button" className="palette-esc" onClick={onClose} aria-label="关闭命令面板"><kbd>Esc</kbd></button>
    </div>
    <ul className="palette-list" id="palette-list" role="listbox" aria-label="命令列表" ref={list} hidden={!results.length}>
      {results.map((command, index) => {
        const heading = command.group !== lastGroup ? command.group : null;
        lastGroup = command.group;
        return <li key={command.key} role="presentation">
          {heading && <div className="palette-group" aria-hidden="true">{heading}</div>}
          <div id={`palette-${command.key}`} role="option" aria-selected={index === currentActive} className={`palette-item${index === currentActive ? ' palette-item-active' : ''}`} onMouseMove={() => setActive(index)} onClick={() => choose(command)}>
            <span className="palette-icon" aria-hidden="true">{command.icon}</span>
            <span className="palette-label">{command.label}</span>
            {command.hint && <span className="palette-hint">{command.hint}</span>}
          </div>
        </li>;
      })}
    </ul>
    {!results.length && <div className="palette-empty" role="status">没有匹配的命令</div>}
  </Modal>;
}

export function routeSymbol(pathname: string) {
  const id = pathname.match(/^\/(?:pairs|strategies)\/([^/]+)/)?.[1];
  if (!id) return undefined;
  try {
    const decoded = decodeURIComponent(id);
    return decoded && decoded !== 'new' ? decoded : undefined;
  } catch {
    return undefined;
  }
}

const recentKey = 'binance_bot_recent_commands';
const readRecent = (): string[] => { try { const value = JSON.parse(localStorage.getItem(recentKey) ?? '[]'); return Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string').slice(0, 5) : []; } catch { return []; } };

interface PaletteHostProps {
  open: boolean;
  setOpen: (open: boolean | ((value: boolean) => boolean)) => void;
  pairs: Pair[] | undefined;
  stale: boolean;
  authEnabled: boolean;
  saving: boolean;
  onLogout: () => void | Promise<void>;
}

function useGlobalShortcuts({ pairs, current, pathname, currentUrl, saving, navigate, setOpen, setHelp }: {
  pairs: Pair[] | undefined;
  current: string | undefined;
  pathname: string;
  currentUrl: string;
  saving: boolean;
  navigate: NavigateFunction;
  setOpen: PaletteHostProps['setOpen'];
  setHelp: (open: boolean) => void;
}) {
  const lead = useRef(0);
  const shortcutState = useRef({ pairs, current, pathname, currentUrl, saving });
  shortcutState.current = { pairs, current, pathname, currentUrl, saving };
  useEffect(() => { if (saving) setOpen(false); }, [saving, setOpen]);
  useEffect(() => {
    const typing = (target: EventTarget | null) => target instanceof HTMLElement && (target.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName) || Boolean(target.closest('[role="menu"], [role="listbox"]')));
    const go = (target: string) => {
      if (shortcutState.current.currentUrl !== target) navigate(target);
    };
    const onKey = (event: KeyboardEvent) => {
      if (event.isComposing || event.keyCode === 229 || event.defaultPrevented) return;
      if ((event.metaKey || event.ctrlKey) && !event.shiftKey && !event.altKey && event.key?.toLowerCase() === 'k') {
        event.preventDefault();
        setOpen(value => value ? false : (!shortcutState.current.saving && !document.querySelector('.ant-modal-root, .ant-drawer-open')));
        return;
      }
      if (event.metaKey || event.ctrlKey || event.altKey || typing(event.target) || document.querySelector('.ant-modal-root, .ant-drawer-open')) {
        lead.current = 0;
        return;
      }
      if (event.key === '?') { lead.current = 0; event.preventDefault(); setHelp(true); return; }
      if (shortcutState.current.saving) { lead.current = 0; return; }
      if (event.key === 'g') { lead.current = Date.now(); return; }
      if (lead.current && Date.now() - lead.current < 1200) {
        lead.current = 0;
        if (event.key === 'o') { go('/'); return; }
        if (event.key === 'b') { go('/backtest'); return; }
        if (event.key === 's') { go('/settings'); return; }
        if (event.key === 'n') { go('/pairs/new'); return; }
      }
      const { pairs: currentPairs, current: activeId, pathname: currentPathname } = shortcutState.current;
      if ((event.key === '[' || event.key === ']') && currentPairs && currentPairs.length > 1 && activeId) {
        const index = currentPairs.findIndex(pair => strategyKey(pair) === activeId || pair.symbol === activeId);
        if (index < 0) return;
        const next = currentPairs[(index + (event.key === ']' ? 1 : -1) + currentPairs.length) % currentPairs.length];
        go(strategyRoute(next, currentPathname.endsWith('/config')));
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [navigate, setOpen, setHelp]);
}

function ShortcutHelpModal({ open, onClose }: { open: boolean; onClose: () => void }) {
  return <Modal open={open} onCancel={onClose} footer={null} title="键盘快捷键" width={440} destroyOnHidden>
    <dl className="shortcut-list">
      <div><dt>打开命令面板</dt><dd><kbd>⌘K</kbd> / <kbd>Ctrl K</kbd></dd></div>
      <div><dt>查看快捷键说明</dt><dd><kbd>?</kbd></dd></div>
      <div><dt>前往策略总览</dt><dd><kbd>g</kbd> <kbd>o</kbd></dd></div>
      <div><dt>前往策略回测</dt><dd><kbd>g</kbd> <kbd>b</kbd></dd></div>
      <div><dt>前往全局设置</dt><dd><kbd>g</kbd> <kbd>s</kbd></dd></div>
      <div><dt>前往新增交易对</dt><dd><kbd>g</kbd> <kbd>n</kbd></dd></div>
      <div><dt>切换上 / 下一个交易对</dt><dd><kbd>[</kbd> / <kbd>]</kbd></dd></div>
    </dl>
  </Modal>;
}

/** Owns the command list, the global shortcuts and the recently-used order. Lives inside ControlProvider to reuse its guarded actions. */
export const PaletteHost = memo(function PaletteHost({ open, setOpen, pairs, stale, authEnabled, saving, onLogout }: PaletteHostProps) {
  const navigate = useNavigate(), { pathname, search } = useLocation();
  const currentUrl = `${pathname}${search}`;
  const { busy, run } = useControls(), { preference, setPreference } = useTheme();
  const [recent, setRecent] = useState<string[]>(readRecent), [help, setHelp] = useState(false);
  const remember = useCallback((key: string) => {
    setRecent(current => {
      const next = [key, ...current.filter(item => item !== key)].slice(0, 5);
      try { localStorage.setItem(recentKey, JSON.stringify(next)); } catch { /* Recent commands are a convenience only. */ }
      return next;
    });
  }, []);
  const current = routeSymbol(pathname);
  useGlobalShortcuts({ pairs, current, pathname, currentUrl, saving, navigate, setOpen, setHelp });
  const closePalette = useCallback(() => setOpen(false), [setOpen]);
  const closeHelp = useCallback(() => setHelp(false), []);
  const commands = useMemo<Command[]>(() => {
    if (!open) return [];
    const go = (target: string) => { if (currentUrl !== target) navigate(target); };
    const all: Command[] = [
      { key: 'go-overview', group: '页面', label: '策略总览', hint: 'g o', keywords: 'overview home 总览 首页', icon: <AppstoreOutlined />, run: () => go('/') },
      { key: 'go-backtest', group: '页面', label: '策略回测', hint: 'g b', keywords: 'backtest replay 回测 回放 历史', icon: <ExperimentOutlined />, run: () => go('/backtest') },
      { key: 'go-settings', group: '页面', label: '全局设置', hint: 'g s', keywords: 'settings 设置 api telegram ntfy', icon: <SettingOutlined />, run: () => go('/settings') },
      { key: 'go-new', group: '页面', label: '新增交易对', hint: 'g n', keywords: 'new add 新增 添加', icon: <PlusOutlined />, run: () => go('/pairs/new') },
      ...(pairs ?? []).flatMap(pair => {
        const key = strategyKey(pair);
        const dir = activeDirection(pair);
        const typeLabel = pair.strategy_type === 'martingale' ? '马丁' : pair.strategy_type === 'trend' ? '趋势' : '网格';
        const nameHint = pair.strategy_name ? ` · ${pair.strategy_name}` : '';
        const guard = strategyActionGuard(pair, stale, Boolean(busy?.has(key)));
        const isGrid = pair.strategy_type !== 'martingale' && pair.strategy_type !== 'trend';
        const closeLabel = pair.strategy_type === 'trend' ? `手动市价平仓 ${pair.symbol}` : `手动结清本轮 ${pair.symbol}`;
        return [
          { key: `pair-${key}`, group: '交易对', label: pair.symbol, hint: `${typeLabel} · ${statusLabel[pair.status]} · ${directionLabel(dir)}${nameHint}`, keywords: `策略 查看 ${typeLabel} ${pair.strategy_name ?? ''}`, icon: <LineChartOutlined />, run: () => go(strategyRoute(pair)) },
          { key: `config-${key}`, group: '交易对', label: `${pair.symbol} 策略参数`, hint: `${typeLabel} · 编辑${nameHint}`, keywords: `config 配置 参数 ${typeLabel} ${pair.strategy_name ?? ''}`, icon: <EditOutlined />, run: () => go(strategyRoute(pair, true)) },
          { key: `toggle-${key}`, group: '操作', label: `${guard.toggleLabel} ${pair.symbol}`, hint: pair.mode === 'LIVE' && !guard.running ? `实盘 · 需确认${nameHint}` : (pair.strategy_name || undefined), keywords: `${guard.running ? 'pause 暂停 停止' : 'resume 恢复 启动'} ${pair.strategy_name ?? ''}`, icon: guard.running ? <PauseOutlined /> : <PlayCircleOutlined />, disabled: guard.toggleDisabled, run: () => void run(pair, guard.toggleAction) },
          ...(isGrid ? [
            { key: `rebalance-${key}`, group: '操作', label: `重建 ${pair.symbol} 网格`, hint: `需确认${nameHint}`, keywords: `rebalance 重建 网格 ${pair.strategy_name ?? ''}`, icon: <ReloadOutlined />, disabled: guard.rebalanceDisabled, run: () => void run(pair, 'rebalance') },
            { key: `reverse-${key}`, group: '操作', label: `反手 ${pair.symbol}（转${directionLabel(guard.nextDirection)}）`, hint: `二次确认${nameHint}`, keywords: `reverse 反手 转向 ${directionLabel(guard.nextDirection)} ${pair.strategy_name ?? ''}`, icon: <SwapOutlined />, disabled: guard.reverseDisabled, run: () => void run(pair, 'reverse') },
          ] : [
            { key: `close-round-${key}`, group: '操作', label: closeLabel, hint: `二次确认${nameHint}`, keywords: `close round 平仓 结清 ${pair.strategy_name ?? ''}`, icon: <CloseCircleOutlined />, disabled: guard.closeRoundDisabled, run: () => void run(pair, 'close_round') },
          ]),
          { key: `cancel-${key}`, group: '操作', label: `撤单并暂停 ${pair.symbol}`, hint: `需确认${nameHint}`, keywords: `cancel 撤单 ${pair.strategy_name ?? ''}`, icon: <StopOutlined />, disabled: guard.cancelDisabled, run: () => void run(pair, 'cancel_all') },
        ];
      }),
      ...(Object.entries(themeLabels) as [ThemePreference, string][]).map(([key, label]) => ({ key: `theme-${key}`, group: '外观', label: `主题：${label}`, hint: preference === key ? '当前' : undefined, keywords: 'theme dark light 主题 深色 浅色', icon: <BulbOutlined />, run: () => setPreference(key) })),
      ...(authEnabled ? [{ key: 'logout', group: '账户', label: '退出登录', keywords: 'logout 退出', icon: <LogoutOutlined />, disabled: saving, run: () => void onLogout() }] : []),
      { key: 'shortcuts', group: '帮助', label: '键盘快捷键', hint: '?', keywords: 'help shortcuts 快捷键 帮助', icon: <QuestionCircleOutlined />, run: () => setHelp(true) },
    ];
    const wrapped = all.map(command => ({ ...command, run: () => { remember(command.key); command.run(); } }));
    const byKey = new Map(wrapped.map(command => [command.key, command]));
    const recents = recent.flatMap(key => { const command = byKey.get(key); return command && !command.disabled ? [{ ...command, group: '最近使用', key: `recent-${command.key}` }] : []; });
    return [...recents, ...wrapped];
  }, [open, currentUrl, pairs, navigate, busy, run, preference, setPreference, authEnabled, saving, onLogout, stale, recent, remember]);
  return <>
    <CommandPalette open={open} onClose={closePalette} commands={commands} />
    <ShortcutHelpModal open={help} onClose={closeHelp} />
  </>;
});
