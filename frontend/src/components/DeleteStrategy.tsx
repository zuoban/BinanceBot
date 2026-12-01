import { useState } from 'react';
import { App, Input } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { api, ApiError, errorMessage, strategyKey } from '../lib/api';
import { useAsyncLock, useMountedRef } from '../lib/asyncGuard';
import { useConfirmDialog } from '../lib/confirmDialog';
import { invalidateStrategyQueries } from '../lib/queries';
import type { Pair } from '../lib/types';
import { useControls } from './Controls';

export function useDeleteStrategy(resetKey?: unknown) {
  const { message } = App.useApp();
  const { confirmWithHandle } = useConfirmDialog(resetKey);
  const client = useQueryClient();
  const controls = useControls('');
  const runDelete = useAsyncLock();
  const [busy, setBusy] = useState(false);
  const mounted = useMountedRef();
  const remove = (pair: Pair, beforeConfirm?: () => Promise<boolean>) => runDelete(async () => {
    if (!mounted.current) return false;
    setBusy(true);
    let deleteStarted = false;
    try {
      if (beforeConfirm && !await beforeConfirm()) return false;
      if (!mounted.current) return false;
      const live = pair.mode === 'LIVE';
      const accepted = await confirmWithHandle(getHandle => ({
        title: `删除 ${pair.symbol} 策略？`,
        content: <div className="delete-confirm-dialog">
          <p>请先暂停策略、等待挂单撤销并平仓。删除不会自动平仓，成交历史和恢复数据会保留；至少需要保留一个交易对。</p>
          {live && <Input aria-label="输入交易对名称以确认删除" placeholder={`输入 ${pair.symbol} 以确认`} autoComplete="off"
            onChange={event => getHandle()?.update?.({ okButtonProps: { danger: true, disabled: event.target.value.trim().toUpperCase() !== pair.symbol.toUpperCase() } })} />}
        </div>,
        okText: '确认删除', okButtonProps: { danger: true, disabled: live }, cancelText: '取消',
      }));
      if (!accepted || !mounted.current) return false;
      // Engine shutdown can take 30 seconds, with additional time for failure recovery and persistence.
      deleteStarted = true;
      const deleteUrl = pair.strategy_id
        ? `/api/strategies/${encodeURIComponent(pair.strategy_id)}`
        : `/api/pairs/${encodeURIComponent(pair.symbol)}`;
      const key = strategyKey(pair);
      await api(deleteUrl, { method: 'DELETE', body: JSON.stringify({ confirm: true }), timeoutMs: 90_000 });
      message.success('策略已删除，历史记录保留');
      controls.clearResult(key);
      if (key !== pair.symbol) controls.clearResult(pair.symbol);
      client.removeQueries({ queryKey: ['snapshot', key] });
      client.removeQueries({ queryKey: ['config', key] });
      if (key !== pair.symbol) {
        client.removeQueries({ queryKey: ['snapshot', pair.symbol] });
        client.removeQueries({ queryKey: ['config', pair.symbol] });
      }
      void invalidateStrategyQueries(client, { accounts: true, history: 'reset' });
      return true;
    } catch (error) {
      if (deleteStarted) {
        void invalidateStrategyQueries(client, { accounts: true, history: 'reset' });
      }
      const uncertain = deleteStarted && error instanceof ApiError && (error.kind === 'invalid-response' || error.status === 502 || error.status === 504);
      message.error(`${errorMessage(error)}${uncertain ? '；删除结果可能已生效，请刷新状态或查看日志后再操作' : ''}`);
      return false;
    } finally {
      if (mounted.current) setBusy(false);
    }
  }, false);
  return { remove, busy };
}
