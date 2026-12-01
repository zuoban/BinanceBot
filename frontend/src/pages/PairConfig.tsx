import { useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, type MutableRefObject } from 'react';
import { flushSync } from 'react-dom';
import { useLocation, useNavigate, useParams, type NavigateFunction } from 'react-router-dom';
import { Alert, App, Button, Card, Form, Space, type FormInstance } from 'antd';
import { ExperimentOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { activeDirection, api, pairPath, pairRoute, post, strategyKey, strategyRoute } from '../lib/api';
import { useConfirmDialog } from '../lib/confirmDialog';
import { invalidateStrategyQueries, usePairs } from '../lib/queries';
import { EditContext } from '../lib/session';
import type { CreatedStrategyResponse, GlobalConfig, GridConfig, MartingaleConfig, Mode, Pair, Snapshot, StrategyType, TrendConfig } from '../lib/types';
import { PageBreadcrumb, PageTitle } from '../components/Common';
import { ErrorNotice } from '../components/ErrorNotice';
import { ConflictReloadButton, FormRevertButton, isConfigConflict } from '../components/FormActions';
import { useDeleteStrategy } from '../components/DeleteStrategy';
import { GridPreview } from '../components/GridPreview';
import { MartingalePreview } from '../components/MartingalePreview';
import { TrendPreview } from '../components/TrendPreview';
import {
  defaults,
  LiveConfigConfirmContent,
  mergeBacktestPrefillToFormValues,
  mergeLoadedConfigToFormValues,
  PairBasicSection,
  PairGridParamsSection,
  PairMartingaleParamsSection,
  PairMartingaleRiskSection,
  PairRiskAndRangeSection,
  PairTrendParamsSection,
  PairTrendRiskSection,
  SaveBarStatus,
  toMartingaleConfig,
  toTrendConfig,
  useLiveSymbolMark,
  type FormValues,
} from '../components/PairConfigSections';
import { defaultGridInterval, isPositiveDecimal, orderAmountError } from '../lib/gridPreview';
import { buildBacktestPrefillFromGrid, buildBacktestPrefillFromMartingale, buildBacktestPrefillFromTrend, type BacktestRoutePrefill } from '../lib/backtest';
import { positiveDecimalText } from '../lib/format';
import { quoteAsset } from '../lib/portfolio';
import { diffGridConfig, diffMartingaleConfig, diffTrendConfig } from '../lib/configDiff';

type LoadedGridConfig = GridConfig & {
  config_version: string;
  strategy_type?: StrategyType;
  strategy_name?: string | null;
  martingale_config?: MartingaleConfig | null;
  trend_config?: TrendConfig | null;
  tick_size?: string;
  step_size?: string;
  min_qty?: string;
  min_notional?: string;
};
type BaselineState = { key: string; config: LoadedGridConfig };

function usePageSubmissionGuard(pathname: string) {
  const { subscribeRouteLeave } = useContext(EditContext);
  const removing = useRef(false), submission = useRef<object | null>(null), page = useRef<object | null>(null), activePreflight = useRef<object | null>(null);
  const [preflightPending, setPreflightPending] = useState(false);
  useLayoutEffect(() => {
    const current = {};
    page.current = current;
    const invalidate = () => {
      if (page.current === current) {
        page.current = null;
        submission.current = null;
        if (activePreflight.current) { activePreflight.current = null; setPreflightPending(false); }
      }
    };
    const unsubscribe = subscribeRouteLeave?.(nextPathname => {
      if (nextPathname !== pathname) invalidate();
    });
    return () => { unsubscribe?.(); invalidate(); };
  }, [pathname, subscribeRouteLeave]);
  return { page, removing, submission, activePreflight, preflightPending, setPreflightPending };
}

function usePairConfigActions({ adding, symbol, cacheKey, pair, baseline, form, refetchGlobal, pathname, navigate }: {
  adding: boolean; symbol: string | undefined; cacheKey: string | undefined; pair: Pair | undefined;
  baseline: React.RefObject<BaselineState | null>; form: FormInstance<FormValues>;
  refetchGlobal: () => Promise<{ data?: GlobalConfig; isError?: boolean; error?: unknown }>; pathname: string; navigate: NavigateFunction;
}) {
  const { page, removing, submission, activePreflight, preflightPending, setPreflightPending } = usePageSubmissionGuard(pathname);
  const edit = useContext(EditContext), client = useQueryClient(), { message } = App.useApp();
  const { confirm } = useConfirmDialog(cacheKey), deletion = useDeleteStrategy(cacheKey);
  const mutation = useMutation({
    mutationFn: (values: FormValues) => {
      let targetPath = '/api/strategies';
      if (!adding) {
        if (!pair) throw new Error('该交易对不存在或已移除');
        if (typeof baseline.current?.config.config_version !== 'string' || !baseline.current.config.config_version || baseline.current.key !== cacheKey) {
          throw new Error('无法确认配置版本，请重新加载策略配置');
        }
        targetPath = pairPath(pair, 'config');
      }
      const strategyType: StrategyType = values.strategy_type ?? baseline.current?.config.strategy_type ?? 'grid';
      const normalizedSymbol = values.symbol.trim().toUpperCase();
      const strategyName = values.strategy_name?.trim() || null;
      const baseMeta = {
        symbol: normalizedSymbol,
        strategy_name: strategyName,
        ...(adding && { strategy_type: strategyType }),
        ...(!adding && { baseline_version: baseline.current?.config.config_version }),
      };
      if (strategyType === 'martingale') {
        const martingaleConfig = toMartingaleConfig(values);
        return post<CreatedStrategyResponse | LoadedGridConfig | string>(targetPath, {
          ...baseMeta,
          direction: martingaleConfig.direction,
          min_liquidation_distance_pct: martingaleConfig.min_liquidation_distance_pct,
          martingale_config: martingaleConfig,
        });
      }
      if (strategyType === 'trend') {
        const trendConfig = toTrendConfig(values);
        return post<CreatedStrategyResponse | LoadedGridConfig | string>(targetPath, {
          ...baseMeta,
          direction: trendConfig.direction === 'SHORT' ? 'SHORT' : 'LONG',
          min_liquidation_distance_pct: trendConfig.min_liquidation_distance_pct,
          trend_config: trendConfig,
        });
      }
      return post<CreatedStrategyResponse | LoadedGridConfig | string>(targetPath, {
        ...baseMeta,
        direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
        grid_interval: values.grid_interval,
        order_amount_usdc: values.order_amount_usdc,
        buy_window: values.buy_window,
        sell_window: values.sell_window,
        post_only: true,
        min_price: values.min_price || null,
        max_price: values.max_price || null,
        max_position_usdc: values.max_position_usdc || null,
        pause_on_max_position: values.pause_on_max_position,
        cancel_opening_on_max_position: values.cancel_opening_on_max_position,
        min_liquidation_distance_pct: values.min_liquidation_distance_pct || null,
      });
    },
    onMutate: () => { edit.setSaving(true); return { submitPage: page.current }; },
    onSuccess: (data, values, context) => {
      if (!page.current || context?.submitPage !== page.current) return;
      flushSync(() => { edit.setDirty(false); edit.setSaving(false); });
      if (!adding && typeof data === 'object' && data && 'grid_interval' in data) {
        form.setFieldsValue(mergeLoadedConfigToFormValues(data));
      }
      const st = values.strategy_type ?? baseline.current?.config.strategy_type;
      const isMartingale = st === 'martingale';
      const isTrend = st === 'trend';
      message.success(
        adding
          ? '策略已添加，保持暂停，请检查配置后手动恢复'
          : isMartingale
            ? '配置已保存（盈亏/风控立即生效，阶梯/首单参数将在下一轮生效）'
            : isTrend
              ? 'CTA 趋势配置已保存并生效'
              : '策略配置已保存并生效',
      );
      const createdId = adding && typeof data === 'object' && data && 'strategy_id' in data ? data.strategy_id : undefined;
      const targetSymbol = adding || !symbol ? (typeof data === 'string' ? data : values.symbol.trim().toUpperCase()) : symbol;
      const nextRoute = createdId
        ? strategyRoute(createdId)
        : adding || !pair
          ? pairRoute(targetSymbol)
          : strategyRoute(pair);
      const nextSnapshotKey = createdId ?? (adding ? targetSymbol : cacheKey ?? targetSymbol);
      navigate(nextRoute, { replace: true });
      void invalidateStrategyQueries(client, { accounts: adding, snapshot: nextSnapshotKey, configSymbol: adding ? undefined : cacheKey, history: adding ? 'reset' : undefined });
    },
    onError: (error, _values, context) => {
      if (page.current && context?.submitPage === page.current) message.error(error.message);
    },
    onSettled: (_data, _error, _values, context) => {
      if (page.current && context?.submitPage === page.current) edit.setSaving(false);
    },
  });
  const remove = async () => {
    if (removing.current || submission.current || !symbol || !pair || !page.current) return;
    const currentPage = page.current;
    removing.current = true; edit.setSaving(true);
    let removed = false;
    try {
      if (edit.dirty && (!await confirm({ title: '放弃未保存的修改？', content: '删除策略会放弃当前表单修改。', okText: '继续', cancelText: '取消' }) || page.current !== currentPage)) return;
      const latest = await refetchGlobal();
      if (page.current !== currentPage) return;
      removed = await deletion.remove(
        { ...pair, mode: (!latest.isError && latest.data ? Boolean(latest.data.has_api_key && latest.data.has_api_secret) : true) ? 'LIVE' : pair.mode },
        async () => page.current === currentPage,
      );
    } finally {
      removing.current = false;
      if (page.current === currentPage) flushSync(() => { if (removed) edit.setDirty(false); edit.setSaving(false); });
    }
    if (removed && page.current === currentPage) navigate('/');
  };
  const submit = async (values: FormValues) => {
    if (removing.current || submission.current || !page.current) return;
    const currentPage = page.current, currentSubmission = {}, preflightToken = {};
    submission.current = currentSubmission;
    activePreflight.current = preflightToken;
    setPreflightPending(true);
    try {
      let latest: { data?: GlobalConfig; isError?: boolean; error?: unknown };
      try {
        latest = await refetchGlobal();
      } finally {
        if (activePreflight.current === preflightToken) {
          activePreflight.current = null;
          setPreflightPending(false);
        }
      }
      if (page.current !== currentPage || submission.current !== currentSubmission) return;
      const currentLive = !latest.isError && latest.data ? Boolean(latest.data.has_api_key && latest.data.has_api_secret) : true;
      const st = values.strategy_type ?? baseline.current?.config.strategy_type;
      const isMartingale = st === 'martingale';
      const isTrend = st === 'trend';
      const gridChanges = adding || !baseline.current || isMartingale || isTrend
        ? null
        : diffGridConfig(baseline.current.config, { ...values, direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG' });
      const martingaleChanges = adding || !baseline.current?.config.martingale_config || !isMartingale
        ? null
        : diffMartingaleConfig(baseline.current.config.martingale_config, toMartingaleConfig(values));
      const trendChanges = adding || !baseline.current?.config.trend_config || !isTrend
        ? null
        : diffTrendConfig(baseline.current.config.trend_config, toTrendConfig(values));
      if (currentLive && !await confirm({ title: adding ? '添加实盘交易对？' : '保存实盘配置？', content: <LiveConfigConfirmContent changes={gridChanges} martingaleChanges={martingaleChanges} trendChanges={trendChanges} values={values} />, okText: '确认保存', cancelText: '取消' })) return;
      if (page.current !== currentPage || submission.current !== currentSubmission) return;
      await mutation.mutateAsync(values).catch(() => { /* Mutation errors are reported by onError. */ });
    } finally {
      if (submission.current === currentSubmission) submission.current = null;
    }
  };
  return { page, submission, preflightPending, edit, mutation, deletionBusy: deletion.busy, remove, submit };
}

function PairConfigSaveBar({ form, strategyType, adding, dirty, saving, isPending, cacheKey, page, baseline, hasPair, deletionBusy, onReset, onRevert, onRemove }: {
  form: FormInstance<FormValues>;
  strategyType: StrategyType;
  adding: boolean;
  dirty: boolean;
  saving: boolean;
  isPending: boolean;
  cacheKey: string | undefined;
  page: { current: unknown };
  baseline: BaselineState | null;
  hasPair: boolean;
  deletionBusy: boolean;
  onReset: () => void;
  onRevert: () => void;
  onRemove: () => void;
}) {
  const submitLabel = adding ? '保存并添加' : strategyType === 'martingale' ? '保存配置' : '保存并立即生效';
  return <>
    <div className={`save-bar${dirty ? ' save-bar-dirty' : ''}`}>
      <SaveBarStatus form={form} adding={adding} dirty={dirty} cacheKey={cacheKey} baseline={baseline} />
      <Space wrap>
        <FormRevertButton form={form} activeRef={page} resetKey={cacheKey} onReset={onReset} onRevert={onRevert} />
        <Button type="primary" htmlType="submit" loading={isPending}>{submitLabel}</Button>
      </Space>
    </div>
    {!adding && <Card className="danger-zone" title="删除策略"><p>删除前请暂停策略、等待挂单撤销并平仓；删除不会自动平仓，历史记录会保留。</p><Button danger disabled={saving || isPending || !hasPair} loading={deletionBusy} onClick={onRemove}>删除策略</Button></Card>}
  </>;
}

function PairConfigPreviewPane({
  strategyType,
  adding,
  ready,
  symbol,
  selectedSymbol,
  mode,
  previewMark,
  latestAtr,
  leverage,
  effectiveMarkRef,
  editedFields,
  form,
  tickSize,
  stepSize,
  minQty,
  minNotional,
  quote,
}: {
  strategyType: StrategyType;
  adding: boolean;
  ready: boolean;
  symbol: string | undefined;
  selectedSymbol: string | undefined;
  mode: Mode | undefined;
  previewMark: string | undefined;
  latestAtr?: string | null;
  leverage?: number | null;
  effectiveMarkRef: MutableRefObject<string | undefined>;
  editedFields: MutableRefObject<Set<string>>;
  form: FormInstance<FormValues>;
  tickSize: string | undefined;
  stepSize: string | undefined;
  minQty: string | undefined;
  minNotional: string | undefined;
  quote: string;
}) {
  const liveMark = useLiveSymbolMark(symbol, mode, !adding && !!symbol);
  const effectiveMark = adding ? previewMark : liveMark;
  effectiveMarkRef.current = effectiveMark;
  useEffect(() => {
    if (!ready || (!stepSize && !minQty && !minNotional)) return;
    if (strategyType === 'trend') {
      const sizing = form.getFieldValue('sizing') as TrendConfig['sizing'] | undefined;
      if (sizing?.mode !== 'fixed_notional') return;
      const fieldPath: ['sizing', 'order_usdc'] = ['sizing', 'order_usdc'];
      const currentErrors = form.getFieldError(fieldPath);
      if (!editedFields.current.has('sizing') && currentErrors.length === 0) return;
      const amountValue = sizing.order_usdc;
      if (amountValue == null || amountValue === '' || !isPositiveDecimal(amountValue)) return;
      const nextError = orderAmountError(amountValue, effectiveMark, { stepSize, minQty, minNotional });
      if (nextError !== (currentErrors[0] ?? null)) {
        void form.validateFields([fieldPath]).catch(() => {});
      }
      return;
    }
    const fieldName = strategyType === 'martingale' ? 'base_order_usdc' : 'order_amount_usdc';
    const currentErrors = form.getFieldError(fieldName);
    if (!editedFields.current.has(fieldName) && currentErrors.length === 0) return;
    const amountValue = form.getFieldValue(fieldName);
    if (amountValue == null || amountValue === '' || !isPositiveDecimal(amountValue)) return;
    const nextError = orderAmountError(amountValue, effectiveMark, { stepSize, minQty, minNotional });
    if (nextError !== (currentErrors[0] ?? null)) {
      void form.validateFields([fieldName]).catch(() => {});
    }
  }, [strategyType, stepSize, minQty, minNotional, effectiveMark, ready, form, editedFields]);
  if (strategyType === 'martingale') {
    return <MartingalePreview key={selectedSymbol ?? 'new'} form={form as unknown as FormInstance<Partial<MartingaleConfig>>} markPrice={effectiveMark} tickSize={tickSize} stepSize={stepSize} leverage={leverage} quote={quote || '报价资产'} />;
  }
  if (strategyType === 'trend') {
    return <TrendPreview key={selectedSymbol ?? 'new'} form={form} markPrice={effectiveMark} latestAtr={latestAtr} tickSize={tickSize} stepSize={stepSize} leverage={leverage} quote={quote || '报价资产'} />;
  }
  return <GridPreview key={selectedSymbol ?? 'new'} form={form as unknown as FormInstance<Partial<Omit<GridConfig, 'post_only'>>>} markPrice={effectiveMark} tickSize={tickSize} stepSize={stepSize} minQty={minQty} minNotional={minNotional} quote={quote || '报价资产'} />;
}

export default function PairConfig() {
  const { id, symbol: routeSymbol } = useParams(), param = id ?? routeSymbol, adding = !param, navigate = useNavigate(), location = useLocation(), { pathname } = location;
  const routePrefill = adding ? (location.state as { prefill?: BacktestRoutePrefill } | null)?.prefill : undefined;
  const pairs = usePairs(), pair = param ? (pairs.data?.find(p => p.strategy_id === param) ?? pairs.data?.find(p => p.symbol === param)) : undefined;
  const symbol = pair?.symbol ?? param, cacheKey = pair ? strategyKey(pair) : param;
  const [ready, setReady] = useState(adding);
  const [form] = Form.useForm<FormValues>();
  const baseline = useRef<BaselineState | null>(null), customInterval = useRef(false), customDirection = useRef(false), appliedSymbol = useRef<string | undefined>(undefined), editedFields = useRef(new Set<string>()), effectiveMarkRef = useRef<string | undefined>(undefined), resetMutation = useRef(() => {});
  const global = useQuery({ queryKey: ['global-config'], queryFn: ({ signal }) => api<GlobalConfig>('/api/global/config', { signal }), refetchOnWindowFocus: false });
  const live = global.data ? global.data.has_api_key && global.data.has_api_secret : pair ? pair.mode === 'LIVE' : true;
  const symbols = useQuery({ queryKey: ['exchange-symbols'], queryFn: ({ signal }) => api<string[]>('/api/exchange/symbols?environment=mainnet', { signal }), enabled: adding, retry: false, refetchOnWindowFocus: false });
  const config = useQuery({ queryKey: ['config', cacheKey, pair?.scoped], queryFn: ({ signal }) => { if (!pair) throw new Error('该交易对不存在或已移除'); return api<LoadedGridConfig>(pairPath(pair, 'config'), { signal }); }, enabled: !!pair, refetchOnWindowFocus: false });
  const { page, submission, preflightPending, edit, mutation, deletionBusy, remove, submit } = usePairConfigActions({ adding, symbol, cacheKey, pair, baseline, form, refetchGlobal: global.refetch, pathname, navigate });
  const { dirty: editDirty, saving: editSaving, setDirty: setEditDirty, setSaving: setEditSaving } = edit;
  resetMutation.current = mutation.reset;
  useEffect(() => {
    setReady(adding);
    effectiveMarkRef.current = undefined;
    baseline.current = null;
    customInterval.current = Boolean(adding && routePrefill?.grid_interval);
    customDirection.current = Boolean(adding && routePrefill);
    appliedSymbol.current = adding ? (routePrefill?.symbol?.trim().toUpperCase() || undefined) : undefined;
    editedFields.current.clear();
    resetMutation.current();
    setEditDirty(false);
    setEditSaving(false);
    form.resetFields();
    if (adding) form.setFieldsValue(routePrefill ? mergeBacktestPrefillToFormValues(routePrefill) : defaults);
  }, [cacheKey, adding, routePrefill, form, setEditDirty, setEditSaving]);
  useEffect(() => {
    if (config.data && config.data.symbol === symbol && !ready && !adding && symbol && cacheKey) {
      baseline.current = { key: cacheKey, config: config.data };
      form.setFieldsValue(mergeLoadedConfigToFormValues(config.data));
      setReady(true);
    }
  }, [config.data, ready, adding, form, symbol, cacheKey]);
  useEffect(() => () => { setEditDirty(false); setEditSaving(false); }, [setEditDirty, setEditSaving]);
  const disabled = !ready || editSaving || deletionBusy || (!adding && !pair);
  const formDisabled = disabled || preflightPending || mutation.isPending;
  const watchedStrategyType = (Form.useWatch('strategy_type', form) as StrategyType | undefined) ?? (adding ? 'grid' : (pair?.strategy_type ?? 'grid'));
  const strategyStatus = useQuery({
    queryKey: ['snapshot', cacheKey, pair?.scoped, 'strategy-config-state'],
    queryFn: ({ signal }) => { if (!pair) throw new Error('该交易对不存在'); return api<Snapshot>(pairPath(pair, 'status'), { signal }); },
    enabled: !adding && !!pair && (watchedStrategyType === 'trend' || watchedStrategyType === 'martingale'),
    refetchOnWindowFocus: false,
  });
  const holdingTrendPosition = Boolean(strategyStatus.data?.trend_state && strategyStatus.data.trend_state.position_state !== 'flat');
  const currentLeverage = strategyStatus.data?.position.leverage ?? null;
  const watchedSymbol = Form.useWatch('symbol', form) as string | undefined;
  const selectedSymbol = adding ? watchedSymbol?.trim().toUpperCase() : symbol, quote = quoteAsset(selectedSymbol ?? '');
  const occupiedLegs = useMemo(() => {
    const legs: { LONG?: string; SHORT?: string; BOTH?: string } = {};
    if (!selectedSymbol || !pairs.data) return legs;
    for (const item of pairs.data) {
      if (item.symbol !== selectedSymbol) continue;
      if (!adding && cacheKey && strategyKey(item) === cacheKey) continue;
      const leg = (item.position_side || activeDirection(item)).toUpperCase();
      const label = item.strategy_name || item.strategy_id || item.symbol;
      if (leg === 'BOTH' && !legs.BOTH) legs.BOTH = label;
      else if (leg === 'LONG' && !legs.LONG) legs.LONG = label;
      else if (leg === 'SHORT' && !legs.SHORT) legs.SHORT = label;
    }
    return legs;
  }, [pairs.data, selectedSymbol, adding, cacheKey]);
  useEffect(() => {
    if (!adding || !ready || editSaving || submission.current || !selectedSymbol || customDirection.current) return;
    const currentDirection = form.getFieldValue('direction');
    if (occupiedLegs.LONG && !occupiedLegs.SHORT && currentDirection !== 'SHORT') {
      form.setFieldValue('direction', 'SHORT');
    } else if (occupiedLegs.SHORT && !occupiedLegs.LONG && currentDirection !== 'LONG') {
      form.setFieldValue('direction', 'LONG');
    }
  }, [adding, ready, editSaving, selectedSymbol, occupiedLegs.LONG, occupiedLegs.SHORT, form, submission]);
  const symbolPreview = useQuery({ queryKey: ['symbol-preview', selectedSymbol], queryFn: ({ signal }) => api<{ symbol: string; last_price?: string | null; mark_price?: string | null; tick_size?: string; step_size?: string; min_qty?: string; min_notional?: string }>(`/api/exchange/symbol-preview?environment=mainnet&symbol=${encodeURIComponent(selectedSymbol ?? '')}`, { signal }), enabled: adding && !!selectedSymbol, retry: false, refetchOnWindowFocus: false });
  const previewLast = positiveDecimalText(symbolPreview.data?.last_price), previewMark = positiveDecimalText(symbolPreview.data?.mark_price);
  const latestPrice = adding ? (previewLast ?? previewMark) : null, previewEffectiveMark = (previewMark ?? previewLast) ?? undefined;
  if (adding) effectiveMarkRef.current = previewEffectiveMark;
  const symbolOptions = useMemo(() => {
    const base = symbols.data ?? [];
    const list = adding && selectedSymbol && !base.includes(selectedSymbol) ? [selectedSymbol, ...base] : base;
    return list.map(value => ({ value, label: value }));
  }, [symbols.data, adding, selectedSymbol]);
  const tickSize = adding ? symbolPreview.data?.tick_size : config.data?.tick_size, stepSize = adding ? symbolPreview.data?.step_size : config.data?.step_size;
  const minQty = adding ? symbolPreview.data?.min_qty : config.data?.min_qty, minNotional = adding ? symbolPreview.data?.min_notional : config.data?.min_notional;
  useEffect(() => {
    if (!adding || !ready || editSaving || submission.current || !selectedSymbol || !previewEffectiveMark || customInterval.current || appliedSymbol.current === selectedSymbol) return;
    const nextInterval = defaultGridInterval(previewEffectiveMark, tickSize);
    if (nextInterval) {
      appliedSymbol.current = selectedSymbol;
      editedFields.current.add('grid_interval');
      form.setFieldValue('grid_interval', nextInterval);
      void form.validateFields(['grid_interval', 'order_amount_usdc']).catch(() => {});
    }
  }, [adding, ready, editSaving, selectedSymbol, previewEffectiveMark, tickSize, form, submission]);
  useEffect(() => {
    if (tickSize && ready && (editedFields.current.has('grid_interval') || form.getFieldError('grid_interval').length > 0)) void form.validateFields(['grid_interval']).catch(() => {});
  }, [tickSize, ready, form]);
  return <div className="config-page">
    <PageBreadcrumb disabled={editSaving} items={!symbol ? [{ label: '策略总览', to: '/' }, { label: '新增交易对' }] : [{ label: '策略总览', to: '/' }, { label: symbol, to: pair ? strategyRoute(pair) : pairRoute(symbol) }, { label: '策略参数' }]} />
    <PageTitle
      title={adding ? '新增交易对' : `${symbol} 策略参数`}
      description={adding ? '新策略创建后保持暂停，检查参数后手动恢复' : watchedStrategyType === 'martingale' ? '风控与止盈参数保存后立即生效，梯队与入场参数将在下一轮生效' : '参数保存后立即生效，请先核对策略设置'}
      extra={
        <Button
          icon={<ExperimentOutlined />}
          disabled={editSaving || deletionBusy || (!adding && (!ready || !pair))}
          onClick={() => {
            const values = form.getFieldsValue(true) as FormValues;
            const targetSym = adding ? values.symbol : symbol;
            const prefill = watchedStrategyType === 'martingale'
              ? buildBacktestPrefillFromMartingale(targetSym, toMartingaleConfig(values))
              : watchedStrategyType === 'trend'
                ? buildBacktestPrefillFromTrend(targetSym, toTrendConfig(values))
                : buildBacktestPrefillFromGrid({ ...values, symbol: targetSym, direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG' });
            const query = prefill.symbol ? `?symbol=${encodeURIComponent(prefill.symbol)}` : '';
            navigate(`/backtest${query}`, { state: { prefill } });
          }}
        >
          回测当前参数
        </Button>
      }
    />
    <ErrorNotice error={pairs.error || config.error} retry={() => { if (pairs.error) void pairs.refetch(); if (!adding && pair) void config.refetch(); }} />
    <ErrorNotice error={mutation.error} />
    {!adding && isConfigConflict(mutation.error, '交易对设置已被其他请求修改', '无法确认配置版本') && <ConflictReloadButton form={form} label="策略配置" activeRef={page} resetKey={cacheKey} refetch={config.refetch} onReset={mutation.reset} onLoaded={data => { if (!symbol || !cacheKey || data.symbol !== symbol) return false; submission.current = null; editedFields.current.clear(); baseline.current = { key: cacheKey, config: data }; form.setFieldsValue(mergeLoadedConfigToFormValues(data)); }} />}
    {pairs.data && !pair && !adding && !pairs.isFetching && <Alert type="warning" title="该交易对不存在或已移除" />}
    {adding && routePrefill && <Alert type="info" showIcon style={{ marginBottom: 16 }} title="已从策略回测带入参数，请核对交易对、策略名称与风控设置后点击「保存并添加」" />}
    <Form<FormValues> className="config-form" form={form} layout="vertical" disabled={formDisabled} onFinish={values => void submit(values)} onValuesChange={changed => {
      submission.current = null;
      for (const key of Object.keys(changed)) editedFields.current.add(key);
      if ('strategy_type' in changed && adding) {
        form.setFieldValue('max_position_usdc', changed.strategy_type === 'martingale' ? null : changed.strategy_type === 'trend' ? '2000' : defaults.max_position_usdc);
        if (changed.strategy_type !== 'trend' && form.getFieldValue('direction') === 'BOTH') {
          form.setFieldValue('direction', 'LONG');
        }
      }
      if ('template' in changed && changed.template && typeof changed.template === 'object' && 'template' in changed.template) {
        const nextTpl = (changed.template as { template?: string }).template;
        if (nextTpl === 'donchian') {
          form.setFieldValue('template', { template: 'donchian', entry_period: 20, exit_period: 10, filter_ema_period: 100 });
        } else if (nextTpl === 'dual_ema') {
          form.setFieldValue('template', { template: 'dual_ema', fast_period: 12, slow_period: 26, min_spread_pct: '0.1', cooldown_bars: 1 });
        } else if (nextTpl === 'supertrend') {
          form.setFieldValue('template', { template: 'supertrend', atr_period: 10, multiplier: '3.0', stop_mode: 'tighter_of_both' });
        }
      }
      if ('sizing' in changed && changed.sizing && typeof changed.sizing === 'object' && 'mode' in changed.sizing) {
        const nextMode = (changed.sizing as { mode?: string }).mode;
        if (nextMode === 'fixed_notional') {
          form.setFieldValue('sizing', { mode: 'fixed_notional', order_usdc: '200' });
        } else if (nextMode === 'fixed_risk_atr') {
          form.setFieldValue('sizing', { mode: 'fixed_risk_atr', risk_usdc: '25', atr_period: 14, stop_atr_mult: '2.5', max_position_usdc: '2000' });
        }
      }
      if ('symbol' in changed) { editedFields.current.delete('grid_interval'); form.setFieldValue('grid_interval', defaults.grid_interval); customInterval.current = false; customDirection.current = false; appliedSymbol.current = undefined; }
      else if ('grid_interval' in changed) customInterval.current = true;
      if ('direction' in changed) customDirection.current = true;
      if (changed.pause_on_max_position) { form.setFieldValue('cancel_opening_on_max_position', false); void form.validateFields(['max_position_usdc']).catch(() => {}); }
      else if (changed.cancel_opening_on_max_position) { form.setFieldValue('pause_on_max_position', false); void form.validateFields(['max_position_usdc']).catch(() => {}); }
      setEditDirty(true);
    }}>
      <PairBasicSection live={live} adding={adding} strategyType={watchedStrategyType} holdingTrendPosition={holdingTrendPosition} formDisabled={formDisabled} selectedSymbol={selectedSymbol} occupiedLegs={occupiedLegs} latestPrice={latestPrice} quote={quote}
        symbolOptions={symbolOptions} symbolsFetching={symbols.isFetching} symbolsError={symbols.isError} previewFetching={symbolPreview.isFetching}
        previewError={adding ? symbolPreview.error : null} onRetrySymbols={() => void symbols.refetch()} onRetryPreview={() => void symbolPreview.refetch()} />
      <div className="config-editor-grid">
        {watchedStrategyType === 'martingale'
          ? <PairMartingaleParamsSection adding={adding} form={form} effectiveMarkRef={effectiveMarkRef} stepSize={stepSize} minQty={minQty} minNotional={minNotional} />
          : watchedStrategyType === 'trend'
            ? <PairTrendParamsSection adding={adding} holdingPosition={holdingTrendPosition} form={form} effectiveMarkRef={effectiveMarkRef} stepSize={stepSize} minQty={minQty} minNotional={minNotional} />
            : <PairGridParamsSection effectiveMarkRef={effectiveMarkRef} tickSize={tickSize} stepSize={stepSize} minQty={minQty} minNotional={minNotional} />}
        <PairConfigPreviewPane strategyType={watchedStrategyType} adding={adding} ready={ready} symbol={symbol} selectedSymbol={selectedSymbol} mode={global.data ? (live ? 'LIVE' : 'PAPER') : pair?.mode} previewMark={previewEffectiveMark} latestAtr={strategyStatus.data?.trend_state?.latest_atr} leverage={currentLeverage} effectiveMarkRef={effectiveMarkRef} editedFields={editedFields} form={form} tickSize={tickSize} stepSize={stepSize} minQty={minQty} minNotional={minNotional} quote={quote} />
      </div>
      {watchedStrategyType === 'martingale'
        ? <PairMartingaleRiskSection adding={adding} form={form} />
        : watchedStrategyType === 'trend'
          ? <PairTrendRiskSection form={form} />
          : <PairRiskAndRangeSection />}
      <PairConfigSaveBar form={form} strategyType={watchedStrategyType} adding={adding} dirty={editDirty} saving={editSaving} isPending={preflightPending || mutation.isPending} cacheKey={cacheKey} page={page} baseline={baseline.current} hasPair={!!pair} deletionBusy={deletionBusy} onReset={mutation.reset} onRemove={() => void remove()}
        onRevert={() => { const base = baseline.current; submission.current = null; editedFields.current.clear(); if (adding) { customInterval.current = Boolean(routePrefill?.grid_interval); customDirection.current = Boolean(routePrefill); appliedSymbol.current = routePrefill?.symbol?.trim().toUpperCase() || undefined; form.setFieldsValue(routePrefill ? mergeBacktestPrefillToFormValues(routePrefill) : defaults); } else if (base && base.key === cacheKey) { form.setFieldsValue(mergeLoadedConfigToFormValues(base.config)); } }} />
    </Form>
  </div>;
}
