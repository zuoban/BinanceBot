import { Button, Dropdown, Tooltip } from 'antd';
import { CloseCircleOutlined, EditOutlined, EyeOutlined, MoreOutlined, PauseOutlined, PlayCircleOutlined, ReloadOutlined, StopOutlined, SwapOutlined } from '@ant-design/icons';
import { useNavigate } from 'react-router-dom';
import { activeDirection, strategyKey, strategyRoute } from '../lib/api';
import { directionLabel } from '../lib/format';
import type { Action, Pair } from '../lib/types';
import { useControls } from './Controls';

const pendingLabel: Record<Action, string> = { pause: '暂停中…', resume: '恢复中…', cancel_all: '撤单中…', rebalance: '重建中…', reverse: '反手中…', close_round: '结清中…' };

export function strategyActionGuard(pair: Pair, stale = false, busy = false) {
  const running = pair.status === 'RUNNING';
  const staleResumeBlocked = !busy && stale && !running;
  const dir = activeDirection(pair);
  const nextDirection: Pair['grid_config']['direction'] = dir === 'SHORT' ? 'LONG' : 'SHORT';
  return {
    running,
    staleResumeBlocked,
    nextDirection,
    toggleAction: (running ? 'pause' : 'resume') as 'pause' | 'resume',
    toggleLabel: running ? '暂停' : '恢复',
    toggleDisabled: busy || staleResumeBlocked,
    rebalanceDisabled: busy || stale || !running,
    reverseDisabled: busy || stale || pair.mode === 'UNKNOWN',
    closeRoundDisabled: busy || stale || pair.mode === 'UNKNOWN',
    cancelDisabled: busy,
  };
}
export function strategySecondaryItems(pair: Pair, stale = false) {
  const guard = strategyActionGuard(pair, stale);
  if (pair.strategy_type === 'martingale' || pair.strategy_type === 'trend') {
    const closeLabel = pair.strategy_type === 'trend' ? '手动市价平仓' : '手动结清本轮';
    return [
      { key: 'close_round', icon: <CloseCircleOutlined aria-hidden="true" />, label: closeLabel, danger: true, disabled: guard.closeRoundDisabled },
      { key: 'cancel_all', icon: <StopOutlined aria-hidden="true" />, label: `撤单并暂停 ${pair.symbol}`, danger: true, disabled: guard.cancelDisabled },
    ];
  }
  return [
    { key: 'rebalance', icon: <ReloadOutlined aria-hidden="true" />, label: `重建 ${pair.symbol} 网格`, disabled: guard.rebalanceDisabled },
    { key: 'reverse', icon: <SwapOutlined aria-hidden="true" />, label: `反手交易（转${directionLabel(guard.nextDirection)}）`, disabled: guard.reverseDisabled },
    { key: 'close_round', icon: <CloseCircleOutlined aria-hidden="true" />, label: '手动市价平仓', danger: true, disabled: guard.closeRoundDisabled },
    { key: 'cancel_all', icon: <StopOutlined aria-hidden="true" />, label: `撤单并暂停 ${pair.symbol}`, danger: true, disabled: guard.cancelDisabled },
  ];
}
export function StrategyToggle({ pair, stale = false, size = 'small', className = 'strategy-toggle', withSymbolAriaLabel = true }: { pair: Pair; stale?: boolean; size?: 'small' | 'middle'; className?: string; withSymbolAriaLabel?: boolean }) {
  const key = strategyKey(pair);
  const { busy, pending, run } = useControls(key);
  const isBusy = busy.has(key);
  const guard = strategyActionGuard(pair, stale, isBusy);
  const active = pending[key];
  const button = <Button className={className} size={size} loading={isBusy} disabled={guard.toggleDisabled}
    icon={guard.running ? <PauseOutlined /> : <PlayCircleOutlined />} aria-label={withSymbolAriaLabel ? `${guard.toggleLabel} ${pair.symbol}` : undefined}
    onClick={() => void run(pair, guard.toggleAction)}>{active ? pendingLabel[active] : guard.toggleLabel}</Button>;
  return guard.staleResumeBlocked
    ? <Tooltip title="状态过期，恢复前请刷新"><span className="strategy-toggle-tip">{button}</span></Tooltip>
    : button;
}
export function StrategyMenu({ pair, stale }: { pair: Pair; stale: boolean }) {
  const navigate = useNavigate();
  const key = strategyKey(pair);
  const { busy, run } = useControls(key);
  return <Dropdown trigger={['click']} disabled={busy.has(key)} menu={{
    items: [
      { key: 'view', icon: <EyeOutlined aria-hidden="true" />, label: '查看策略' },
      { key: 'edit', icon: <EditOutlined aria-hidden="true" />, label: '编辑策略' },
      { type: 'divider' },
      ...strategySecondaryItems(pair, stale),
    ],
    onClick: ({ key: actionKey }) => {
      if (actionKey === 'view') { navigate(strategyRoute(pair)); return; }
      if (actionKey === 'edit') { navigate(strategyRoute(pair, true)); return; }
      void run(pair, actionKey as Action);
    },
  }}>
    <Button size="small" icon={<MoreOutlined />} aria-label={`${pair.symbol} 更多操作`} />
  </Dropdown>;
}
