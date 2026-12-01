import { useEffect, useMemo, useRef, useState, type ChangeEvent } from 'react';
import { useLocation, useNavigate, useSearchParams } from 'react-router-dom';
import { Alert, App, Button, Card, Col, Descriptions, Empty, Form, Input, InputNumber, Modal, Row, Segmented, Select, Space, Switch, Table } from 'antd';
import { CopyOutlined, DownloadOutlined, ExperimentOutlined, PauseCircleOutlined, PlayCircleOutlined, PlusOutlined, StopOutlined, UploadOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { api, post, strategyKey } from '../lib/api';
import {
  BACKTEST_DAY_PRESETS,
  BACKTEST_INTERVAL_OPTIONS,
  MAX_WEB_BACKTEST_CANDLES,
  MAX_WEB_BACKTEST_DAYS,
  buildBacktestPrefillFromGrid,
  buildBacktestPrefillFromMartingale,
  buildBacktestPrefillFromTrend,
  estimateBacktestCandles,
  formatFundingImpact,
  type BacktestRoutePrefill,
} from '../lib/backtest';
import { parseSignedDecimal, percentToDecimalRate } from '../lib/decimal';
import { compactNumber, number, positiveDecimalText, positivePrice, quantity, supertrendStopModeLabel, time } from '../lib/format';
import {
  MAX_CONFIG_NOTIONAL_OR_PRICE,
  defaultGridInterval,
  exceeds,
  gridIntervalError,
  isPositiveDecimal,
  orderAmountError,
  priceRangeError,
} from '../lib/gridPreview';
import { defaultMartingaleConfig, validateMartingaleConfigClient } from '../lib/martingalePreview';
import { defaultTrendConfig, validateTrendConfig } from '../lib/trendPreview';
import { copyText, downloadBlob } from '../lib/exportCsv';
import {
  MAX_PRESET_FILE_BYTES,
  backtestPresetFilename,
  buildBacktestStrategyPreset,
  parseBacktestStrategyPreset,
} from '../lib/backtestPreset';
import { quoteAsset } from '../lib/portfolio';
import { usePairs } from '../lib/queries';
import type {
  BacktestRequest,
  BacktestResult,
  MartingaleBaseOrderType,
  MartingaleSweepInput,
  MartingaleSweepRow,
  Pair,
  StrategyType,
  TrendDirectionMode,
  TrendSizingMode,
  TrendSweepInput,
  TrendSweepRow,
  TrendTemplateConfig,
} from '../lib/types';
import { useDocumentTitle } from '../lib/documentTitle';
import { BacktestCharts } from '../components/BacktestCharts';
import { DirectionTag, PageBreadcrumb, PageTitle, Pnl, SignalChip, StrategyTypeTag } from '../components/Common';
import { ErrorNotice } from '../components/ErrorNotice';
import { toMartingaleConfig, toTrendConfig } from '../components/PairConfigSections';

type PositionPolicy = 'limit' | 'pause' | 'cancel_opening';

interface BacktestFormValues {
  strategy_type: StrategyType;
  symbol?: string;
  direction: TrendDirectionMode;
  interval: string;
  days: number;
  grid_interval: string;
  order_amount_usdc: string;
  buy_window: number;
  sell_window: number;
  capital: string;
  maker_fee_pct: string;
  taker_fee_pct: string;
  slippage_bps: string;
  funding_rate_pct: string;
  min_price: string | null;
  max_price: string | null;
  max_position_usdc: string | null;
  max_position_policy: PositionPolicy;
  min_liquidation_distance_pct: string | null;
  // Martingale fields
  base_order_usdc: string;
  safety_order_usdc: string;
  max_safety_orders: number;
  price_deviation_pct: string;
  step_scale: string;
  volume_scale: string;
  active_safety_window: number;
  take_profit_pct: string;
  trailing_tp_callback_pct: string | null;
  stop_loss_pct: string | null;
  stop_after_stop_loss: boolean;
  auto_restart: boolean;
  base_order_type: MartingaleBaseOrderType;
  post_only_safety: boolean;
  entry_rsi_enabled: boolean;
  entry_rsi_interval: string;
  entry_rsi_period: number;
  entry_rsi_threshold: string;
  trend_ema_enabled: boolean;
  trend_ema_interval: string;
  trend_ema_period: number;
  stop_loss_cooldown_bars: number;
  // Trend fields
  template: TrendTemplateConfig;
  sizing: TrendSizingMode;
  atr_period: number;
  stop_atr_mult: string | null;
  trailing_activation_pct: string | null;
  trailing_callback_pct: string | null;
  trailing_atr_mult: string | null;
  sl_update_debounce_pct: string;
  adx_filter_enabled: boolean;
  adx_period: number;
  adx_min_adx: string;
  // Sweep
  sweep_enabled: boolean;
  sweep_price_deviation_pct: string;
  sweep_step_scale: string;
  sweep_volume_scale: string;
  sweep_take_profit_pct: string;
  trend_sweep_enabled: boolean;
  sweep_primary_periods: string;
  sweep_secondary_params: string;
  sweep_stop_atr_mults: string;
  sweep_trailing_atr_mults: string;
}

const DEFAULT_MG = defaultMartingaleConfig();
const DEFAULT_TREND = defaultTrendConfig();

const DEFAULT_VALUES: BacktestFormValues = {
  strategy_type: 'grid',
  symbol: undefined,
  direction: 'LONG',
  interval: '5m',
  days: 7,
  grid_interval: '1',
  order_amount_usdc: '100',
  buy_window: 3,
  sell_window: 3,
  capital: '1000',
  maker_fee_pct: '0.02',
  taker_fee_pct: '0.05',
  slippage_bps: '2',
  funding_rate_pct: '0',
  min_price: null,
  max_price: null,
  max_position_usdc: '1000',
  max_position_policy: 'pause',
  min_liquidation_distance_pct: null,
  base_order_usdc: DEFAULT_MG.base_order_usdc,
  safety_order_usdc: DEFAULT_MG.safety_order_usdc,
  max_safety_orders: DEFAULT_MG.max_safety_orders,
  price_deviation_pct: DEFAULT_MG.price_deviation_pct,
  step_scale: DEFAULT_MG.step_scale,
  volume_scale: DEFAULT_MG.volume_scale,
  active_safety_window: DEFAULT_MG.active_safety_window,
  take_profit_pct: DEFAULT_MG.take_profit_pct,
  trailing_tp_callback_pct: DEFAULT_MG.trailing_tp_callback_pct,
  stop_loss_pct: DEFAULT_MG.stop_loss_pct,
  stop_after_stop_loss: DEFAULT_MG.stop_after_stop_loss,
  auto_restart: DEFAULT_MG.auto_restart,
  base_order_type: DEFAULT_MG.base_order_type,
  post_only_safety: DEFAULT_MG.post_only_safety,
  entry_rsi_enabled: false,
  entry_rsi_interval: '15m',
  entry_rsi_period: 14,
  entry_rsi_threshold: '35',
  trend_ema_enabled: Boolean(DEFAULT_MG.trend_ema_filter),
  trend_ema_interval: DEFAULT_MG.trend_ema_filter?.interval ?? '1h',
  trend_ema_period: DEFAULT_MG.trend_ema_filter?.period ?? 50,
  stop_loss_cooldown_bars: DEFAULT_MG.stop_loss_cooldown_bars ?? 4,
  template: DEFAULT_TREND.template,
  sizing: DEFAULT_TREND.sizing,
  atr_period: DEFAULT_TREND.atr_period,
  stop_atr_mult: DEFAULT_TREND.stop_atr_mult,
  trailing_activation_pct: DEFAULT_TREND.trailing_activation_pct,
  trailing_callback_pct: DEFAULT_TREND.trailing_callback_pct,
  trailing_atr_mult: DEFAULT_TREND.trailing_atr_mult,
  sl_update_debounce_pct: DEFAULT_TREND.sl_update_debounce_pct,
  adx_filter_enabled: Boolean(DEFAULT_TREND.adx_filter),
  adx_period: DEFAULT_TREND.adx_filter?.period ?? 14,
  adx_min_adx: DEFAULT_TREND.adx_filter?.min_adx ?? '20',
  sweep_enabled: false,
  sweep_price_deviation_pct: '1.0, 1.5, 2.0',
  sweep_step_scale: '1.2',
  sweep_volume_scale: '1.5',
  sweep_take_profit_pct: '1.0, 1.2, 1.5',
  trend_sweep_enabled: false,
  sweep_primary_periods: '14, 20, 30',
  sweep_secondary_params: '10',
  sweep_stop_atr_mults: '2.0, 2.5',
  sweep_trailing_atr_mults: '',
};

const rsiIntervalOptions = [
  { value: '1m', label: '1m' },
  { value: '3m', label: '3m' },
  { value: '5m', label: '5m' },
  { value: '15m', label: '15m' },
  { value: '30m', label: '30m' },
  { value: '1h', label: '1h' },
  { value: '4h', label: '4h' },
  { value: '1d', label: '1d' },
];

function parseDecimalCsv(text: string): string[] {
  return text
    .split(/[\s,，]+/)
    .map(item => item.trim())
    .filter(item => item.length > 0);
}

function parseIntCsv(text: string): number[] {
  return parseDecimalCsv(text)
    .map(item => Number.parseInt(item, 10))
    .filter(n => Number.isInteger(n) && n > 0);
}

const directionOptions = [
  { value: 'LONG', label: '做多 · 买入开仓 / 卖出平仓' },
  { value: 'SHORT', label: '做空 · 卖出开仓 / 买入平仓' },
];
const trendDirectionOptions = [
  { value: 'LONG', label: '做多 · 只跟随多头趋势' },
  { value: 'SHORT', label: '做空 · 只跟随空头趋势' },
  { value: 'BOTH', label: '双向反手 · 先平后反手开仓' },
];

const policyOptions = [
  { value: 'pause', label: '达到上限暂停策略' },
  { value: 'limit', label: '仅限制开仓' },
  { value: 'cancel_opening', label: '达到上限仅撤开仓单' },
];

function policyFromFlags(pause?: boolean, cancelOpening?: boolean): PositionPolicy {
  if (pause) return 'pause';
  if (cancelOpening) return 'cancel_opening';
  return 'limit';
}

function formValuesFromPrefill(prefill: BacktestRoutePrefill): Partial<BacktestFormValues> {
  if (prefill.strategy_type === 'trend' && prefill.trend_config) {
    const tr = prefill.trend_config;
    return {
      strategy_type: 'trend',
      ...(prefill.symbol ? { symbol: prefill.symbol } : {}),
      direction: tr.direction,
      interval: tr.kline_interval,
      template: tr.template,
      sizing: tr.sizing,
      atr_period: tr.atr_period,
      stop_atr_mult: tr.stop_atr_mult ?? null,
      trailing_activation_pct: tr.trailing_activation_pct ?? null,
      trailing_callback_pct: tr.trailing_callback_pct ?? null,
      trailing_atr_mult: tr.trailing_atr_mult ?? null,
      sl_update_debounce_pct: tr.sl_update_debounce_pct,
      max_position_usdc: tr.max_position_usdc ?? null,
      min_liquidation_distance_pct: tr.min_liquidation_distance_pct ?? null,
      adx_filter_enabled: Boolean(tr.adx_filter),
      adx_period: tr.adx_filter?.period ?? 14,
      adx_min_adx: tr.adx_filter?.min_adx ?? '20',
    };
  }
  if (prefill.strategy_type === 'martingale' && prefill.martingale_config) {
    const mg = prefill.martingale_config;
    return {
      strategy_type: 'martingale',
      ...(prefill.symbol ? { symbol: prefill.symbol } : {}),
      direction: mg.direction,
      base_order_usdc: mg.base_order_usdc,
      safety_order_usdc: mg.safety_order_usdc,
      max_safety_orders: mg.max_safety_orders,
      price_deviation_pct: mg.price_deviation_pct,
      step_scale: mg.step_scale,
      volume_scale: mg.volume_scale,
      active_safety_window: mg.active_safety_window,
      take_profit_pct: mg.take_profit_pct,
      trailing_tp_callback_pct: mg.trailing_tp_callback_pct ?? null,
      stop_loss_pct: mg.stop_loss_pct ?? null,
      stop_after_stop_loss: mg.stop_after_stop_loss,
      auto_restart: mg.auto_restart,
      base_order_type: mg.base_order_type,
      post_only_safety: mg.post_only_safety,
      max_position_usdc: mg.max_position_usdc ?? null,
      min_liquidation_distance_pct: mg.min_liquidation_distance_pct ?? null,
      entry_rsi_enabled: Boolean(mg.entry_rsi),
      entry_rsi_interval: mg.entry_rsi?.interval ?? '15m',
      entry_rsi_period: mg.entry_rsi?.period ?? 14,
      entry_rsi_threshold: mg.entry_rsi?.threshold ?? (mg.direction === 'SHORT' ? '65' : '35'),
      trend_ema_enabled: Boolean(mg.trend_ema_filter),
      trend_ema_interval: mg.trend_ema_filter?.interval ?? '1h',
      trend_ema_period: mg.trend_ema_filter?.period ?? 50,
      stop_loss_cooldown_bars: mg.stop_loss_cooldown_bars ?? 0,
    };
  }
  return {
    strategy_type: 'grid',
    ...(prefill.symbol ? { symbol: prefill.symbol } : {}),
    ...(prefill.direction ? { direction: prefill.direction } : {}),
    ...(prefill.grid_interval ? { grid_interval: prefill.grid_interval } : {}),
    ...(prefill.order_amount_usdc ? { order_amount_usdc: prefill.order_amount_usdc } : {}),
    ...(prefill.buy_window != null ? { buy_window: prefill.buy_window } : {}),
    ...(prefill.sell_window != null ? { sell_window: prefill.sell_window } : {}),
    min_price: prefill.min_price ?? null,
    max_price: prefill.max_price ?? null,
    max_position_usdc: prefill.max_position_usdc ?? null,
    max_position_policy: policyFromFlags(prefill.pause_on_max_position, prefill.cancel_opening_on_max_position),
    min_liquidation_distance_pct: prefill.min_liquidation_distance_pct ?? null,
  };
}

export default function Backtest() {
  useDocumentTitle('策略回测 · Grid Console');
  const { message } = App.useApp();
  const [form] = Form.useForm<BacktestFormValues>();
  const location = useLocation();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const pairs = usePairs();

  const routeState = location.state as { prefill?: BacktestRoutePrefill } | null;
  const routePrefill = routeState?.prefill;
  const querySymbol = searchParams.get('symbol')?.trim().toUpperCase() || undefined;

  const customInterval = useRef(Boolean(routePrefill?.grid_interval));
  const appliedSymbol = useRef<string | undefined>(undefined);
  const prefillApplied = useRef(false);
  const queryApplied = useRef(false);
  const activeController = useRef<AbortController | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const runSeq = useRef(0);

  const [running, setRunning] = useState(false);
  const [runError, setRunError] = useState<Error | null>(null);
  const [importModalOpen, setImportModalOpen] = useState(false);
  const [importText, setImportText] = useState('');
  const [importError, setImportError] = useState<string | null>(null);
  const [executedRun, setExecutedRun] = useState<{
    data: BacktestResult;
    minPrice: string | null;
    maxPrice: string | null;
  } | null>(null);
  const result = executedRun?.data ?? null;

  useEffect(() => {
    if (prefillApplied.current) return;
    prefillApplied.current = true;
    if (routePrefill) {
      if (routePrefill.grid_interval) customInterval.current = true;
      if (routePrefill.symbol) appliedSymbol.current = routePrefill.symbol;
      form.setFieldsValue({ ...DEFAULT_VALUES, ...formValuesFromPrefill(routePrefill) });
      return;
    }
    if (querySymbol) {
      form.setFieldsValue({ ...DEFAULT_VALUES, symbol: querySymbol });
    }
  }, [form, routePrefill, querySymbol]);

  useEffect(() => {
    if (queryApplied.current || routePrefill || !querySymbol || !pairs.data) return;
    queryApplied.current = true;
    const matched = pairs.data.find(pair => pair.symbol === querySymbol);
    if (matched) {
      customInterval.current = true;
      appliedSymbol.current = matched.symbol;
      const prefill = matched.strategy_type === 'martingale' && matched.martingale_config
        ? buildBacktestPrefillFromMartingale(matched.symbol, matched.martingale_config)
        : matched.strategy_type === 'trend' && matched.trend_config
          ? buildBacktestPrefillFromTrend(matched.symbol, matched.trend_config)
          : buildBacktestPrefillFromGrid(matched.grid_config);
      form.setFieldsValue(formValuesFromPrefill(prefill));
    }
  }, [form, pairs.data, querySymbol, routePrefill]);

  useEffect(() => () => {
    activeController.current?.abort();
  }, []);

  const symbols = useQuery({
    queryKey: ['exchange-symbols'],
    queryFn: ({ signal }) => api<string[]>('/api/exchange/symbols?environment=mainnet', { signal }),
    retry: false,
    refetchOnWindowFocus: false,
  });

  const watchedStrategyType = (Form.useWatch('strategy_type', form) as StrategyType | undefined) ?? DEFAULT_VALUES.strategy_type;
  const watchedDirection = (Form.useWatch('direction', form) as TrendDirectionMode | undefined) ?? DEFAULT_VALUES.direction;
  const watchedTrendTemplate = Form.useWatch(['template', 'template'], form) ?? 'donchian';
  const watchedTrendSizing = Form.useWatch(['sizing', 'mode'], form) ?? 'fixed_notional';
  const watchedAdxEnabled = Boolean(Form.useWatch('adx_filter_enabled', form));
  const watchedRsiEnabled = Boolean(Form.useWatch('entry_rsi_enabled', form));
  const watchedTrendEmaEnabled = Boolean(Form.useWatch('trend_ema_enabled', form));
  const watchedSweepEnabled = Boolean(Form.useWatch('sweep_enabled', form));
  const watchedTrendSweepEnabled = Boolean(Form.useWatch('trend_sweep_enabled', form));
  const watchedSymbol = Form.useWatch('symbol', form) as string | undefined;
  const watchedInterval = (Form.useWatch('interval', form) as string | undefined) ?? DEFAULT_VALUES.interval;
  const watchedDays = Form.useWatch('days', form) as number | undefined;
  const selectedSymbol = watchedSymbol?.trim().toUpperCase() || undefined;
  const quote = quoteAsset(selectedSymbol ?? '');

  const symbolPreview = useQuery({
    queryKey: ['symbol-preview', selectedSymbol],
    queryFn: ({ signal }) => api<{ symbol: string; last_price?: string | null; mark_price?: string | null; tick_size?: string; step_size?: string; min_qty?: string; min_notional?: string }>(`/api/exchange/symbol-preview?environment=mainnet&symbol=${encodeURIComponent(selectedSymbol ?? '')}`, { signal }),
    enabled: !!selectedSymbol,
    retry: false,
    refetchOnWindowFocus: false,
  });

  const previewLast = positiveDecimalText(symbolPreview.data?.last_price);
  const previewMark = positiveDecimalText(symbolPreview.data?.mark_price);
  const latestPrice = previewLast ?? previewMark;
  const effectiveMark = previewMark ?? previewLast ?? undefined;
  const tickSize = symbolPreview.data?.tick_size;
  const stepSize = symbolPreview.data?.step_size;
  const minQty = symbolPreview.data?.min_qty;
  const minNotional = symbolPreview.data?.min_notional;

  useEffect(() => {
    if (!selectedSymbol || !effectiveMark || customInterval.current || appliedSymbol.current === selectedSymbol) return;
    const nextInterval = defaultGridInterval(effectiveMark, tickSize);
    if (nextInterval) {
      appliedSymbol.current = selectedSymbol;
      form.setFieldValue('grid_interval', nextInterval);
      void form.validateFields(['grid_interval', 'order_amount_usdc']).catch(() => {});
    }
  }, [selectedSymbol, effectiveMark, tickSize, form]);

  const symbolOptions = useMemo(() => {
    const base = new Set(symbols.data ?? []);
    if (selectedSymbol) base.add(selectedSymbol);
    for (const pair of pairs.data ?? []) base.add(pair.symbol);
    return [...base].sort().map(value => ({ value, label: value }));
  }, [symbols.data, pairs.data, selectedSymbol]);

  const pairImportOptions = useMemo(
    () => (pairs.data ?? []).map((pair: Pair) => {
      const dir = (pair.strategy_type === 'martingale'
        ? pair.martingale_config?.direction
        : pair.strategy_type === 'trend'
          ? pair.trend_config?.direction
          : undefined) ?? pair.grid_config.direction;
      const tag = pair.strategy_type === 'martingale' ? '马丁' : pair.strategy_type === 'trend' ? '趋势' : '网格';
      const dirText = dir === 'SHORT' ? '做空' : dir === 'BOTH' ? '双向' : '做多';
      return { value: strategyKey(pair), label: `${pair.symbol} · ${tag} · ${dirText}` };
    }),
    [pairs.data],
  );

  const estimatedCandles = useMemo(
    () => (watchedDays != null ? estimateBacktestCandles(watchedInterval, Number(watchedDays)) : null),
    [watchedInterval, watchedDays],
  );
  const exceedsCandleLimit = estimatedCandles !== null && estimatedCandles > MAX_WEB_BACKTEST_CANDLES;

  const importPairConfig = (keyOrSymbol: string) => {
    const matched = pairs.data?.find(pair => strategyKey(pair) === keyOrSymbol || pair.symbol === keyOrSymbol);
    if (!matched) return;
    customInterval.current = true;
    appliedSymbol.current = matched.symbol;
    const prefill = matched.strategy_type === 'martingale' && matched.martingale_config
      ? buildBacktestPrefillFromMartingale(matched.symbol, matched.martingale_config)
      : matched.strategy_type === 'trend' && matched.trend_config
        ? buildBacktestPrefillFromTrend(matched.symbol, matched.trend_config)
        : buildBacktestPrefillFromGrid(matched.grid_config);
    form.setFieldsValue(formValuesFromPrefill(prefill));
    void form.validateFields().catch(() => {});
  };

  const buildCurrentPreset = () => {
    const values = form.getFieldsValue(true) as BacktestFormValues;
    const strategyType: StrategyType = values.strategy_type ?? 'grid';
    const symbol = values.symbol?.trim().toUpperCase() || undefined;
    const backtest = {
      interval: values.interval,
      days: Number(values.days),
      capital: String(values.capital ?? DEFAULT_VALUES.capital).trim(),
      maker_fee_pct: String(values.maker_fee_pct ?? DEFAULT_VALUES.maker_fee_pct).trim(),
      taker_fee_pct: String(values.taker_fee_pct ?? DEFAULT_VALUES.taker_fee_pct).trim(),
      slippage_bps: String(values.slippage_bps ?? DEFAULT_VALUES.slippage_bps).trim(),
      funding_rate_pct: String(values.funding_rate_pct ?? DEFAULT_VALUES.funding_rate_pct).trim(),
    };
    if (strategyType === 'martingale') {
      const martingaleConfig = toMartingaleConfig({
        ...values,
        direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
      });
      return buildBacktestStrategyPreset({ strategyType, symbol, backtest, martingaleConfig });
    }
    if (strategyType === 'trend') {
      const trendConfig = { ...toTrendConfig(values), kline_interval: values.interval };
      return buildBacktestStrategyPreset({ strategyType, symbol, backtest, trendConfig });
    }
    const policy = values.max_position_policy ?? 'pause';
    return buildBacktestStrategyPreset({
      strategyType: 'grid',
      symbol,
      backtest,
      gridConfig: {
        direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
        grid_interval: String(values.grid_interval ?? '').trim(),
        order_amount_usdc: String(values.order_amount_usdc ?? '').trim(),
        buy_window: Number(values.buy_window),
        sell_window: Number(values.sell_window),
        min_price: values.min_price != null && String(values.min_price).trim() !== '' ? String(values.min_price).trim() : null,
        max_price: values.max_price != null && String(values.max_price).trim() !== '' ? String(values.max_price).trim() : null,
        max_position_usdc: values.max_position_usdc != null && String(values.max_position_usdc).trim() !== '' ? String(values.max_position_usdc).trim() : null,
        pause_on_max_position: policy === 'pause',
        cancel_opening_on_max_position: policy === 'cancel_opening',
      },
    });
  };

  const handleExportJson = () => {
    const preset = buildCurrentPreset();
    const json = JSON.stringify(preset, null, 2);
    downloadBlob(new Blob([json], { type: 'application/json;charset=utf-8' }), backtestPresetFilename(preset));
    message.success('已导出策略配置 JSON');
  };

  const handleCopyJson = async () => {
    const preset = buildCurrentPreset();
    const ok = await copyText(JSON.stringify(preset, null, 2));
    if (ok) {
      message.success('已复制策略配置 JSON');
    } else {
      message.error('复制失败，请手动导出 JSON 文件');
    }
  };

  const openImportModal = () => {
    setImportError(null);
    setImportModalOpen(true);
  };

  const handleImportFileChange = async (event: ChangeEvent<HTMLInputElement>) => {
    const file = event.target.files?.[0];
    event.target.value = '';
    if (!file) return;
    if (file.size > MAX_PRESET_FILE_BYTES) {
      setImportError('策略文件过大，请选择 256 KB 以内的 JSON 文件');
      return;
    }
    try {
      const content = await file.text();
      setImportText(content);
      setImportError(null);
    } catch {
      setImportError('读取文件失败，请重新选择或直接粘贴 JSON 内容');
    }
  };

  const handleApplyImport = () => {
    const parsed = parseBacktestStrategyPreset(importText);
    if (!parsed.ok) {
      setImportError(parsed.error);
      return;
    }
    customInterval.current = true;
    appliedSymbol.current = parsed.data.symbol;
    form.setFieldsValue({
      ...DEFAULT_VALUES,
      ...formValuesFromPrefill(parsed.data.prefill),
      ...(parsed.data.backtest ?? {}),
    });
    void form.validateFields().catch(() => {});
    setImportModalOpen(false);
    setImportText('');
    setImportError(null);
    message.success(`已导入策略配置：${parsed.data.summary}`);
  };

  const handleCreateStrategy = () => {
    const values = form.getFieldsValue(true) as BacktestFormValues;
    const strategyType: StrategyType = values.strategy_type ?? 'grid';
    const symbol = values.symbol?.trim().toUpperCase() || undefined;
    const prefill: BacktestRoutePrefill = strategyType === 'martingale'
      ? buildBacktestPrefillFromMartingale(
        symbol,
        toMartingaleConfig({ ...values, direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG' }),
      )
      : strategyType === 'trend'
        ? buildBacktestPrefillFromTrend(symbol, { ...toTrendConfig(values), kline_interval: values.interval })
        : buildBacktestPrefillFromGrid({
          symbol,
          direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
          grid_interval: String(values.grid_interval ?? '').trim(),
          order_amount_usdc: String(values.order_amount_usdc ?? '').trim(),
          buy_window: Number(values.buy_window),
          sell_window: Number(values.sell_window),
          min_price: values.min_price != null && String(values.min_price).trim() !== '' ? String(values.min_price).trim() : null,
          max_price: values.max_price != null && String(values.max_price).trim() !== '' ? String(values.max_price).trim() : null,
          max_position_usdc: values.max_position_usdc != null && String(values.max_position_usdc).trim() !== '' ? String(values.max_position_usdc).trim() : null,
          pause_on_max_position: (values.max_position_policy ?? 'pause') === 'pause',
          cancel_opening_on_max_position: values.max_position_policy === 'cancel_opening',
          min_liquidation_distance_pct: values.min_liquidation_distance_pct ?? null,
        });
    navigate('/strategies/new', { state: { prefill } });
  };

  const handleCancel = () => {
    activeController.current?.abort();
    activeController.current = null;
    runSeq.current += 1;
    setRunning(false);
  };

  const handleSubmit = async (values: BacktestFormValues) => {
    const symbol = values.symbol?.trim().toUpperCase();
    if (!symbol) return;
    const makerFeeRate = percentToDecimalRate(values.maker_fee_pct);
    const takerFeeRate = percentToDecimalRate(values.taker_fee_pct);
    const fundingRate8h = percentToDecimalRate(values.funding_rate_pct);
    if (makerFeeRate === null || takerFeeRate === null || fundingRate8h === null) return;

    const strategyType = values.strategy_type ?? 'grid';
    let martingaleSweep: MartingaleSweepInput | null = null;
    if (strategyType === 'martingale' && values.sweep_enabled) {
      const priceDeviations = parseDecimalCsv(values.sweep_price_deviation_pct);
      const stepScales = parseDecimalCsv(values.sweep_step_scale);
      const volumeScales = parseDecimalCsv(values.sweep_volume_scale);
      const takeProfits = parseDecimalCsv(values.sweep_take_profit_pct);
      if (priceDeviations.length && stepScales.length && volumeScales.length && takeProfits.length) {
        martingaleSweep = {
          price_deviation_pct: priceDeviations,
          step_scale: stepScales,
          volume_scale: volumeScales,
          take_profit_pct: takeProfits,
        };
      }
    }
    let trendSweep: TrendSweepInput | null = null;
    if (strategyType === 'trend' && values.trend_sweep_enabled) {
      trendSweep = {
        primary_periods: parseIntCsv(values.sweep_primary_periods || ''),
        secondary_params: parseDecimalCsv(values.sweep_secondary_params || ''),
        stop_atr_mults: parseDecimalCsv(values.sweep_stop_atr_mults || ''),
        trailing_atr_mults: parseDecimalCsv(values.sweep_trailing_atr_mults || ''),
      };
    }

    activeController.current?.abort();
    const controller = new AbortController();
    activeController.current = controller;
    const seq = ++runSeq.current;
    setRunning(true);
    setRunError(null);

    const trendCfg = strategyType === 'trend'
      ? { ...toTrendConfig(values), kline_interval: values.interval }
      : undefined;
    const req: BacktestRequest = strategyType === 'martingale'
      ? {
        symbol,
        strategy_type: 'martingale',
        direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
        martingale_config: toMartingaleConfig({ ...values, direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG' }),
        ...(martingaleSweep ? { martingale_sweep: martingaleSweep } : {}),
        interval: values.interval,
        days: Number(values.days),
        maker_fee_rate: makerFeeRate,
        taker_fee_rate: takerFeeRate,
        slippage_bps: String(values.slippage_bps ?? '2').trim(),
        funding_rate_8h: fundingRate8h,
        capital: String(values.capital).trim(),
      }
      : strategyType === 'trend' && trendCfg
        ? {
          symbol,
          strategy_type: 'trend',
          direction: trendCfg.direction === 'SHORT' ? 'SHORT' : 'LONG',
          trend_config: trendCfg,
          ...(trendSweep ? { trend_sweep: trendSweep } : {}),
          interval: values.interval,
          days: Number(values.days),
          maker_fee_rate: makerFeeRate,
          taker_fee_rate: takerFeeRate,
          slippage_bps: String(values.slippage_bps ?? '2').trim(),
          funding_rate_8h: fundingRate8h,
          capital: String(values.capital).trim(),
        }
        : {
          symbol,
          strategy_type: 'grid',
          direction: values.direction === 'SHORT' ? 'SHORT' : 'LONG',
        grid_interval: String(values.grid_interval).trim(),
        order_amount_usdc: String(values.order_amount_usdc).trim(),
        buy_window: Number(values.buy_window),
        sell_window: Number(values.sell_window),
        min_price: values.min_price ? String(values.min_price).trim() : null,
        max_price: values.max_price ? String(values.max_price).trim() : null,
        max_position_usdc: values.max_position_usdc ? String(values.max_position_usdc).trim() : null,
        pause_on_max_position: values.max_position_policy === 'pause',
        cancel_opening_on_max_position: values.max_position_policy === 'cancel_opening',
        interval: values.interval,
        days: Number(values.days),
        maker_fee_rate: makerFeeRate,
        taker_fee_rate: takerFeeRate,
        slippage_bps: String(values.slippage_bps ?? '2').trim(),
        funding_rate_8h: fundingRate8h,
        capital: String(values.capital).trim(),
      };

    try {
      const response = await post<BacktestResult>('/api/backtest', req, {
        timeoutMs: 95_000,
        readOnly: true,
        signal: controller.signal,
      });
      if (runSeq.current !== seq) return;
      setExecutedRun({ data: response, minPrice: req.min_price ?? null, maxPrice: req.max_price ?? null });
    } catch (error) {
      if (controller.signal.aborted || runSeq.current !== seq) return;
      setRunError(error instanceof Error ? error : new Error(String(error)));
    } finally {
      if (runSeq.current === seq) {
        activeController.current = null;
        setRunning(false);
      }
    }
  };

  const resultQuote = result ? quoteAsset(result.symbol) : quote;
  const fundingImpact = result ? formatFundingImpact(result.report.funding) : null;
  const finalPositionParsed = result ? parseSignedDecimal(result.report.final_position) : null;
  const hasFinalPosition = Boolean(finalPositionParsed && finalPositionParsed.n !== 0n);

  return (
    <div className="backtest-page">
      <PageBreadcrumb items={[{ label: '策略总览', to: '/' }, { label: '策略回测' }]} />
      <PageTitle
        title="策略回测"
        description="基于币安公开历史 K 线离线回放策略参数，不读写交易账户与数据库"
        extra={
          <Space wrap className="backtest-header-actions">
            {pairImportOptions.length > 0 && (
              <Select<string>
                className="backtest-import-select"
                placeholder="导入已有策略参数"
                aria-label="导入已有策略参数"
                options={pairImportOptions}
                onSelect={importPairConfig}
                value={undefined}
              />
            )}
            <Button icon={<UploadOutlined />} onClick={openImportModal}>导入策略</Button>
            <Button icon={<DownloadOutlined />} onClick={handleExportJson}>导出策略</Button>
            <Button icon={<CopyOutlined />} onClick={() => void handleCopyJson()}>复制 JSON</Button>
          </Space>
        }
      />

      <Alert
        type="info"
        showIcon
        className="backtest-disclaimer"
        title="回放模型说明：挂单触价即按挂单价成交，不模拟排队位置、部分成交、杠杆与强平，结果偏乐观，仅用于对比参数。"
      />

      <Form<BacktestFormValues>
        form={form}
        layout="vertical"
        className="backtest-form"
        initialValues={DEFAULT_VALUES}
        onFinish={values => void handleSubmit(values)}
        onValuesChange={changed => {
          if ('symbol' in changed) {
            customInterval.current = false;
            appliedSymbol.current = undefined;
          } else if ('grid_interval' in changed) {
            customInterval.current = true;
          }
          if ('strategy_type' in changed && changed.strategy_type !== 'trend' && form.getFieldValue('direction') === 'BOTH') {
            form.setFieldValue('direction', 'LONG');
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
          if ('max_position_policy' in changed) {
            void form.validateFields(['max_position_usdc']).catch(() => {});
          }
        }}
      >
        <div className="backtest-form-grid">
          <Card title="标的与回测周期">
            <Row gutter={[16, 16]}>
              <Col span={24}>
                <Form.Item name="strategy_type" label="回测策略类型">
                  <Segmented
                    block
                    options={[
                      { value: 'grid', label: '网格策略' },
                      { value: 'martingale', label: '马丁格尔（DCA加仓）' },
                      { value: 'trend', label: 'CTA 趋势' },
                    ]}
                  />
                </Form.Item>
              </Col>
              <Col xs={24} md={12}>
                <Form.Item
                  name="symbol"
                  label="合约交易对"
                  rules={[{ required: true, message: '请选择合约交易对' }]}
                  extra={
                    symbols.isError ? <span>交易对加载失败 <Button type="link" size="small" onClick={() => void symbols.refetch()}>重试</Button></span>
                    : selectedSymbol ? (
                      symbolPreview.isFetching ? '正在获取交易规则与价格…'
                      : symbolPreview.error ? <span className="negative">规则加载失败：{symbolPreview.error.message} <Button type="link" size="small" onClick={() => void symbolPreview.refetch()}>重试</Button></span>
                      : latestPrice ? `最新价格：${latestPrice}${quote ? ` ${quote}` : ''}` : undefined
                    ) : undefined
                  }
                >
                  <Select
                    showSearch
                    optionFilterProp="label"
                    placeholder={symbols.isFetching ? '正在加载交易对…' : '搜索并选择交易对'}
                    loading={symbols.isFetching}
                    notFoundContent="没有匹配的交易对"
                    options={symbolOptions}
                  />
                </Form.Item>
              </Col>
              <Col xs={24} md={12}>
                <Form.Item name="direction" label="交易方向" rules={[{ required: true }]}>
                  <Select options={watchedStrategyType === 'trend' ? trendDirectionOptions : directionOptions} />
                </Form.Item>
              </Col>
              <Col xs={24} md={12}>
                <Form.Item name="interval" label="K 线周期" rules={[{ required: true }]}>
                  <Select options={[...BACKTEST_INTERVAL_OPTIONS]} />
                </Form.Item>
              </Col>
              <Col xs={24} md={12}>
                <Form.Item
                  name="days"
                  label="回测天数"
                  extra={
                    <div className="backtest-days-extra">
                      <div className="backtest-day-presets">
                        {BACKTEST_DAY_PRESETS.map(preset => (
                          <button
                            key={preset}
                            type="button"
                            className={`backtest-preset-btn${Number(watchedDays) === preset ? ' backtest-preset-active' : ''}`}
                            onClick={() => {
                              form.setFieldValue('days', preset);
                              void form.validateFields(['days']).catch(() => {});
                            }}
                          >
                            {preset}天
                          </button>
                        ))}
                      </div>
                      {estimatedCandles !== null && (
                        <span className={exceedsCandleLimit ? 'negative' : undefined}>
                          预计约 {estimatedCandles.toLocaleString('en-US')} 根 K 线（上限 {MAX_WEB_BACKTEST_CANDLES.toLocaleString('en-US')}）
                        </span>
                      )}
                    </div>
                  }
                  rules={[
                    { required: true, message: '请输入回测天数' },
                    ({ getFieldValue }) => ({
                      validator: (_, value) => {
                        const n = Number(value);
                        if (!Number.isInteger(n) || n < 1 || n > MAX_WEB_BACKTEST_DAYS) {
                          return Promise.reject(new Error(`回测天数必须在 1–${MAX_WEB_BACKTEST_DAYS} 之间`));
                        }
                        const est = estimateBacktestCandles(String(getFieldValue('interval') || '5m'), n);
                        if (est !== null && est > MAX_WEB_BACKTEST_CANDLES) {
                          return Promise.reject(new Error(`预计 ${est.toLocaleString('en-US')} 根 K 线，超出 45,000 上限`));
                        }
                        return Promise.resolve();
                      },
                    }),
                  ]}
                >
                  <InputNumber min={1} max={MAX_WEB_BACKTEST_DAYS} precision={0} className="full-width-input" />
                </Form.Item>
              </Col>
            </Row>
          </Card>

          <Card title={watchedStrategyType === 'martingale' ? '马丁格尔与回放设定' : watchedStrategyType === 'trend' ? 'CTA 趋势信号与定仓设定' : '网格与回放设定'}>
            <Row gutter={[16, 16]}>
              {watchedStrategyType === 'trend' ? <>
                <Col xs={24} sm={12}>
                  <Form.Item name={['template', 'template']} label="趋势信号模板" rules={[{ required: true }]}>
                    <Select
                      options={[
                        { value: 'donchian', label: '唐奇安通道突破 (Donchian)' },
                        { value: 'dual_ema', label: '双 EMA 均线交叉 (Dual EMA)' },
                        { value: 'supertrend', label: '超级趋势 (Supertrend)' },
                      ]}
                    />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12}>
                  <Form.Item name={['sizing', 'mode']} label="单笔仓位计算" rules={[{ required: true }]}>
                    <Select
                      options={[
                        { value: 'fixed_notional', label: '固定名义价值' },
                        { value: 'fixed_risk_atr', label: 'ATR 等风险定仓' },
                      ]}
                    />
                  </Form.Item>
                </Col>
                {watchedTrendTemplate === 'donchian' && <>
                  <Col xs={8}>
                    <Form.Item name={['template', 'entry_period']} label="突破入场周期" rules={[{ required: true }]}>
                      <InputNumber min={2} max={500} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name={['template', 'exit_period']} label="反向离场周期" rules={[{ required: true }]}>
                      <InputNumber min={1} max={500} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name={['template', 'filter_ema_period']} label="过滤 EMA（可选）">
                      <InputNumber min={5} max={500} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
                {watchedTrendTemplate === 'dual_ema' && <>
                  <Col xs={6}>
                    <Form.Item name={['template', 'fast_period']} label="快线周期" rules={[{ required: true }]}>
                      <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['template', 'slow_period']} label="慢线周期" rules={[{ required: true }]}>
                      <InputNumber min={3} max={500} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['template', 'min_spread_pct']} label="最小差值 (%)" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0" max="10" className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['template', 'cooldown_bars']} label="冷却柱数" rules={[{ required: true }]}>
                      <InputNumber min={0} max={20} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
                {watchedTrendTemplate === 'supertrend' && <>
                  <Col xs={8}>
                    <Form.Item name={['template', 'atr_period']} label="Supertrend ATR" rules={[{ required: true }]}>
                      <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name={['template', 'multiplier']} label="通道乘数" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0.5" max="10" className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name={['template', 'stop_mode']} label="止损联动" rules={[{ required: true }]}>
                      <Select
                        options={[
                          { value: 'tighter_of_both', label: supertrendStopModeLabel.tighter_of_both },
                          { value: 'supertrend_band', label: supertrendStopModeLabel.supertrend_band },
                          { value: 'fixed_atr_mult', label: supertrendStopModeLabel.fixed_atr_mult },
                        ]}
                      />
                    </Form.Item>
                  </Col>
                </>}
                {watchedTrendSizing === 'fixed_notional' ? (
                  <Col xs={12}>
                    <Form.Item name={['sizing', 'order_usdc']} label="单笔名义价值" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0" className="full-width-input" />
                    </Form.Item>
                  </Col>
                ) : <>
                  <Col xs={6}>
                    <Form.Item name={['sizing', 'risk_usdc']} label="单笔风险" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0" className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['sizing', 'atr_period']} label="定仓 ATR" rules={[{ required: true }]}>
                      <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['sizing', 'stop_atr_mult']} label="止损 ATR 倍数" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0.5" max="10" className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={6}>
                    <Form.Item name={['sizing', 'max_position_usdc']} label="单笔仓位上限" rules={[{ required: true }]}>
                      <InputNumber stringMode min="0" className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
                <Col xs={12} sm={6}>
                  <Form.Item name="atr_period" label="风控 ATR 周期" rules={[{ required: true }]}>
                    <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={6}>
                  <Form.Item name="stop_atr_mult" label="初始止损 ATR">
                    <InputNumber stringMode min="0.5" max="15" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={6}>
                  <Form.Item name="trailing_activation_pct" label="移动激活 (%)">
                    <InputNumber stringMode min="0" max="100" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={6}>
                  <Form.Item name="trailing_callback_pct" label="回调移动止损 (%)">
                    <InputNumber stringMode min="0" max="50" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={6}>
                  <Form.Item name="trailing_atr_mult" label="ATR 吊灯倍数">
                    <InputNumber stringMode min="0.5" max="15" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={6}>
                  <Form.Item
                    name="sl_update_debounce_pct"
                    label="防抖阈值 (%)"
                    rules={[() => ({
                      validator: () => {
                        const errs = validateTrendConfig(toTrendConfig(form.getFieldsValue(true) as Partial<BacktestFormValues>));
                        return errs.length ? Promise.reject(new Error(errs[0])) : Promise.resolve();
                      },
                    })]}
                  >
                    <InputNumber stringMode min="0.01" max="10" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="adx_filter_enabled" label="ADX 震荡过滤" valuePropName="checked">
                    <Switch checkedChildren="启用" unCheckedChildren="关闭" />
                  </Form.Item>
                </Col>
                {watchedAdxEnabled && <>
                  <Col xs={12} sm={8}>
                    <Form.Item name="adx_period" label="ADX 周期">
                      <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={12} sm={8}>
                    <Form.Item name="adx_min_adx" label="ADX 最小强度">
                      <InputNumber stringMode min="0" max="100" className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
              </> : watchedStrategyType === 'martingale' ? <>
                <Col xs={12}>
                  <Form.Item name="base_order_usdc" label="首单金额" rules={[{ required: true, message: '请输入首单金额' }]}>
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12}>
                  <Form.Item name="safety_order_usdc" label="安全单金额" rules={[{ required: true, message: '请输入安全单金额' }]}>
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="max_safety_orders" label="最大安全单数" rules={[{ required: true }]}>
                    <InputNumber min={1} max={15} precision={0} className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="price_deviation_pct" label="初始间距 (%)" rules={[{ required: true }]}>
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="step_scale" label="间距倍数" rules={[{ required: true }]}>
                    <InputNumber stringMode min="1" max="5" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="volume_scale" label="金额倍数" rules={[{ required: true }]}>
                    <InputNumber stringMode min="1" max="5" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="take_profit_pct" label="止盈比例 (%)" rules={[{ required: true }]}>
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="trailing_tp_callback_pct" label="追踪回调 (%)">
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="stop_loss_pct" label="硬止损 (%)" rules={[() => ({
                    validator: () => {
                      const errs = validateMartingaleConfigClient(toMartingaleConfig(form.getFieldsValue(true)));
                      return errs.length ? Promise.reject(new Error(errs[0])) : Promise.resolve();
                    },
                  })]}>
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="base_order_type" label="首单方式">
                    <Select options={[{ value: 'MARKET', label: '市价单' }, { value: 'LIMIT', label: '限价单' }]} />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="auto_restart" label="止盈自动新轮" valuePropName="checked">
                    <Switch checkedChildren="开启" unCheckedChildren="关闭" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="stop_after_stop_loss" label="止损后停止" valuePropName="checked">
                    <Switch checkedChildren="停止" unCheckedChildren="继续" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="stop_loss_cooldown_bars" label="止损冷却根数">
                    <InputNumber min={0} max={200} precision={0} className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12} sm={8}>
                  <Form.Item name="entry_rsi_enabled" label={`RSI 过滤 (${watchedDirection === 'SHORT' ? '≥' : '≤'})`} valuePropName="checked">
                    <Switch checkedChildren="启用" unCheckedChildren="关闭" />
                  </Form.Item>
                </Col>
                {watchedRsiEnabled && <>
                  <Col xs={8}>
                    <Form.Item name="entry_rsi_interval" label="RSI 周期 K 线">
                      <Select options={rsiIntervalOptions} />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name="entry_rsi_period" label="周期长度">
                      <InputNumber min={2} max={100} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                  <Col xs={8}>
                    <Form.Item name="entry_rsi_threshold" label="触发阈值">
                      <InputNumber stringMode min="1" max="99" className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
                <Col xs={12} sm={8}>
                  <Form.Item name="trend_ema_enabled" label="趋势 EMA 过滤" valuePropName="checked">
                    <Switch checkedChildren="启用" unCheckedChildren="关闭" />
                  </Form.Item>
                </Col>
                {watchedTrendEmaEnabled && <>
                  <Col xs={12} sm={8}>
                    <Form.Item name="trend_ema_interval" label="趋势 EMA K 线">
                      <Select options={rsiIntervalOptions} />
                    </Form.Item>
                  </Col>
                  <Col xs={12} sm={8}>
                    <Form.Item name="trend_ema_period" label="EMA 周期 (5–500)">
                      <InputNumber min={5} max={500} precision={0} className="full-width-input" />
                    </Form.Item>
                  </Col>
                </>}
              </> : <>
                <Col xs={24} md={12}>
                  <Form.Item
                    name="grid_interval"
                    label="网格间距"
                    dependencies={['symbol']}
                    rules={[
                      { required: true, message: '请输入网格间距' },
                      () => ({
                        validator: (_, value) => {
                          if (value == null || value === '') return Promise.resolve();
                          if (!isPositiveDecimal(value)) return Promise.reject(new Error('网格间距必须大于 0'));
                          const error = gridIntervalError(value, tickSize);
                          return error ? Promise.reject(new Error(error)) : Promise.resolve();
                        },
                      }),
                    ]}
                  >
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={24} md={12}>
                  <Form.Item
                    name="order_amount_usdc"
                    label="每格金额（报价资产）"
                    dependencies={['symbol']}
                    rules={[
                      { required: true, message: '请输入每格金额' },
                      () => ({
                        validator: (_, value) => {
                          if (value == null || value === '') return Promise.resolve();
                          if (!isPositiveDecimal(value)) return Promise.reject(new Error('每格金额必须大于 0'));
                          const error = orderAmountError(value, effectiveMark, { stepSize, minQty, minNotional });
                          return error ? Promise.reject(new Error(error)) : Promise.resolve();
                        },
                      }),
                    ]}
                  >
                    <InputNumber stringMode min="0" className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12}>
                  <Form.Item name="buy_window" label="买单窗口" rules={[{ required: true }]}>
                    <InputNumber min={1} max={50} precision={0} className="full-width-input" />
                  </Form.Item>
                </Col>
                <Col xs={12}>
                  <Form.Item name="sell_window" label="卖单窗口" rules={[{ required: true }]}>
                    <InputNumber min={1} max={50} precision={0} className="full-width-input" />
                  </Form.Item>
                </Col>
              </>}
              <Col xs={12} sm={6}>
                <Form.Item
                  name="capital"
                  label="参考资金"
                  rules={[
                    { required: true, message: '请输入参考资金' },
                    () => ({
                      validator: (_, value) => {
                        if (value == null || value === '') return Promise.resolve();
                        if (!isPositiveDecimal(value)) return Promise.reject(new Error('参考资金必须大于 0'));
                        return exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE)
                          ? Promise.reject(new Error('参考资金超出允许上限'))
                          : Promise.resolve();
                      },
                    }),
                  ]}
                >
                  <InputNumber stringMode min="0" className="full-width-input" />
                </Form.Item>
              </Col>
              <Col xs={12} sm={6}>
                <Form.Item
                  name="maker_fee_pct"
                  label="Maker 费率（%）"
                  rules={[
                    { required: true, message: '请输入费率' },
                    () => ({
                      validator: (_, value) => {
                        const rate = percentToDecimalRate(value);
                        const parsed = parseSignedDecimal(rate);
                        if (!parsed || parsed.n < 0n || parsed.n >= 10n ** BigInt(parsed.s)) {
                          return Promise.reject(new Error('费率需在 0–100% 之间'));
                        }
                        return Promise.resolve();
                      },
                    }),
                  ]}
                >
                  <InputNumber stringMode min="0" max="99.99" className="full-width-input" />
                </Form.Item>
              </Col>
              <Col xs={12} sm={6}>
                <Form.Item name="taker_fee_pct" label="Taker 费率（%）" rules={[{ required: true, message: '请输入 Taker 费率' }]}>
                  <InputNumber stringMode min="0" max="99.99" className="full-width-input" />
                </Form.Item>
              </Col>
              <Col xs={12} sm={6}>
                <Form.Item name="slippage_bps" label="滑点 (bps)" rules={[{ required: true, message: '请输入滑点' }]}>
                  <InputNumber stringMode min="0" max="500" className="full-width-input" />
                </Form.Item>
              </Col>
              <Col xs={12} sm={6}>
                <Form.Item
                  name="funding_rate_pct"
                  label="8h 资金费率（%）"
                  rules={[
                    { required: true, message: '请输入资金费率' },
                    () => ({
                      validator: (_, value) => {
                        const rate = percentToDecimalRate(value);
                        const parsed = parseSignedDecimal(rate);
                        if (!parsed) return Promise.reject(new Error('请输入合法的百分比'));
                        const absN = parsed.n < 0n ? -parsed.n : parsed.n;
                        if (absN * 10n > 10n ** BigInt(parsed.s)) {
                          return Promise.reject(new Error('绝对值不能超过 10%'));
                        }
                        return Promise.resolve();
                      },
                    }),
                  ]}
                >
                  <InputNumber stringMode min="-10" max="10" className="full-width-input" />
                </Form.Item>
              </Col>
            </Row>
          </Card>
        </div>

        <Card title={watchedStrategyType === 'martingale' ? '仓位上限与参数网格扫描 (Sweep)' : '可选价格范围与仓位上限'} className="backtest-limits-card">
          <Row gutter={[16, 16]} align="top">
            {watchedStrategyType === 'grid' && <>
              <Col xs={24} sm={12} md={6}>
                <Form.Item
                  name="min_price"
                  label="最低价格（可选）"
                  dependencies={['max_price']}
                  rules={[({ getFieldValue }) => ({
                    validator: (_, value) => {
                      const error = priceRangeError('min', value, getFieldValue('max_price'));
                      return error ? Promise.reject(new Error(error)) : Promise.resolve();
                    },
                  })]}
                >
                  <InputNumber stringMode min="0" className="full-width-input" />
                </Form.Item>
              </Col>
              <Col xs={24} sm={12} md={6}>
                <Form.Item
                  name="max_price"
                  label="最高价格（可选）"
                  dependencies={['min_price']}
                  rules={[({ getFieldValue }) => ({
                    validator: (_, value) => {
                      const error = priceRangeError('max', getFieldValue('min_price'), value);
                      return error ? Promise.reject(new Error(error)) : Promise.resolve();
                    },
                  })]}
                >
                  <InputNumber stringMode min="0" className="full-width-input" />
                </Form.Item>
              </Col>
            </>}
            <Col xs={24} sm={12} md={6}>
              <Form.Item
                name="max_position_usdc"
                label="最大持仓名义价值"
                dependencies={['max_position_policy', 'strategy_type']}
                rules={[({ getFieldValue }) => ({
                  validator: (_, value) => {
                    const stType = getFieldValue('strategy_type') as StrategyType | undefined;
                    const policy = getFieldValue('max_position_policy') as PositionPolicy | undefined;
                    if (stType === 'grid' && (policy === 'pause' || policy === 'cancel_opening')) {
                      if (!isPositiveDecimal(value)) {
                        return Promise.reject(new Error(policy === 'pause' ? '暂停策略需要大于 0 的持仓上限' : '撤开仓单需要大于 0 的持仓上限'));
                      }
                      return exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE)
                        ? Promise.reject(new Error('最大持仓金额超出允许上限'))
                        : Promise.resolve();
                    }
                    if (value == null || value === '') return Promise.resolve();
                    if (!isPositiveDecimal(value)) return Promise.reject(new Error('请输入大于 0 的持仓上限'));
                    return exceeds(value, MAX_CONFIG_NOTIONAL_OR_PRICE)
                      ? Promise.reject(new Error('最大持仓金额超出允许上限'))
                      : Promise.resolve();
                  },
                })]}
              >
                <InputNumber stringMode min="0" className="full-width-input" />
              </Form.Item>
            </Col>
            {watchedStrategyType === 'grid' && (
              <Col xs={24} sm={12} md={6}>
                <Form.Item name="max_position_policy" label="上限处理方式">
                  <Segmented block options={policyOptions.map(o => ({ value: o.value, label: o.value === 'pause' ? '暂停' : o.value === 'limit' ? '限开仓' : '撤开仓' }))} />
                </Form.Item>
              </Col>
            )}
            {watchedStrategyType === 'martingale' && <>
              <Col xs={24} sm={12} md={6}>
                <Form.Item name="sweep_enabled" label="开启多参数组合扫描（≤24 组）" valuePropName="checked">
                  <Switch checkedChildren="开启" unCheckedChildren="关闭" />
                </Form.Item>
              </Col>
              {watchedSweepEnabled && <>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_price_deviation_pct" label="初始间距列表 (%)" extra="逗号分隔，如 1.0, 1.5, 2.0">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_step_scale" label="间距倍数列表">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_volume_scale" label="金额倍数列表">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_take_profit_pct" label="止盈列表 (%)">
                    <Input />
                  </Form.Item>
                </Col>
              </>}
            </>}
            {watchedStrategyType === 'trend' && <>
              <Col xs={24} sm={12} md={6}>
                <Form.Item name="trend_sweep_enabled" label="开启 CTA 参数扫描（≤24 组）" valuePropName="checked">
                  <Switch checkedChildren="开启" unCheckedChildren="关闭" />
                </Form.Item>
              </Col>
              {watchedTrendSweepEnabled && <>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_primary_periods" label="主周期列表" extra="唐奇安入场/快线/ST周期，逗号分隔">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_secondary_params" label="次参数列表" extra="离场/慢线/ST乘数，留空沿用当前">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_stop_atr_mults" label="初始止损 ATR 列表">
                    <Input />
                  </Form.Item>
                </Col>
                <Col xs={24} sm={12} md={6}>
                  <Form.Item name="sweep_trailing_atr_mults" label="吊灯 ATR 倍数列表">
                    <Input />
                  </Form.Item>
                </Col>
              </>}
            </>}
          </Row>
          <div className="backtest-run-bar">
            <span className="muted">
              {tickSize && stepSize ? `规则：tick ${tickSize} · step ${stepSize} · 最小金额 ${minNotional ?? '--'}` : '选择交易对后将自动读取币安合约精度规则'}
            </span>
            <Space wrap>
              {running && (
                <Button icon={<StopOutlined />} onClick={handleCancel}>取消</Button>
              )}
              <Button icon={<PlusOutlined />} onClick={handleCreateStrategy}>
                添加为策略
              </Button>
              <Button type="primary" htmlType="submit" icon={<PlayCircleOutlined />} loading={running}>
                {running ? '正在回测…' : '运行回测'}
              </Button>
            </Space>
          </div>
        </Card>
      </Form>

      <ErrorNotice error={runError} />

      {!result ? (
        <Card className="backtest-empty-card">
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description={running ? '正在下载历史 K 线并执行网格回放…' : '配置交易对与网格参数后点击「运行回测」，即可查看净收益、回撤曲线与统计指标'}
          >
            {!running && <span className="muted"><ExperimentOutlined aria-hidden="true" /> 支持从策略参数页一键导入当前参数</span>}
          </Empty>
        </Card>
      ) : (
        <div className="backtest-results">
          <div className="backtest-result-meta">
            <strong className="numeric">{result.symbol}</strong>
            <StrategyTypeTag type={result.strategy_type} />
            <DirectionTag direction={result.direction} />
            <span className="muted numeric">
              {time(result.start_ms)} 至 {time(result.end_ms)} · {result.report.candles.toLocaleString('en-US')} 根 {result.interval} K 线
            </span>
            {result.cached_klines && <SignalChip tier="blue" compact>命中行情缓存</SignalChip>}
            {result.report.paused_at_ms !== null && (
              <SignalChip tier="yellow" icon={<PauseCircleOutlined />}>
                于 {time(result.report.paused_at_ms)} 暂停{result.report.pause_reason ? `：${result.report.pause_reason}` : ''}
              </SignalChip>
            )}
          </div>

          {result.warnings.map((warning, idx) => (
            <Alert key={idx} type="warning" showIcon title={warning} className="backtest-warning-alert" />
          ))}

          <section className="backtest-summary-band" aria-label="回测核心指标">
            <div className="backtest-summary-cell">
              <span className="backtest-summary-label">净收益合计</span>
              <strong className="backtest-summary-value">
                <Pnl value={result.report.net_total} />
                {resultQuote && <small>{resultQuote}</small>}
              </strong>
              <span className="backtest-summary-sub numeric">
                收益率 {compactNumber(result.report.return_pct)}% · 参考资金 {compactNumber(result.capital)}
              </span>
            </div>
            <div className="backtest-summary-cell">
              <span className="backtest-summary-label">最大回撤</span>
              <strong className="backtest-summary-value negative numeric">
                {number(result.report.max_drawdown)}
                {resultQuote && <small>{resultQuote}</small>}
              </strong>
              <span className="backtest-summary-sub numeric">回撤率 {compactNumber(result.report.max_drawdown_pct)}%</span>
            </div>
            <div className="backtest-summary-cell">
              <span className="backtest-summary-label">胜率 / 盈亏比</span>
              <strong className="backtest-summary-value numeric">{compactNumber(result.report.win_rate)}%</strong>
              <span className="backtest-summary-sub numeric">
                盈亏比 {result.report.profit_factor != null ? compactNumber(result.report.profit_factor) : '--'} · 轮/笔 {result.report.rounds_or_trades}
              </span>
            </div>
            <div className="backtest-summary-cell">
              <span className="backtest-summary-label">同期持有对比 (Buy & Hold)</span>
              <strong className="backtest-summary-value numeric">{compactNumber(result.report.buy_hold_return_pct)}%</strong>
              <span className="backtest-summary-sub numeric">
                持有最大回撤 {compactNumber(result.report.buy_hold_max_drawdown_pct)}% · 止损 {result.report.stop_loss_hits} 次
              </span>
            </div>
          </section>

          <Card title="收益与期末拆解" className="backtest-breakdown-card">
            <Descriptions column={{ xs: 1, sm: 2, md: 3 }} size="small">
              <Descriptions.Item label="已实现盈亏">
                <Pnl value={result.report.realized_pnl} /> {resultQuote}
              </Descriptions.Item>
              <Descriptions.Item label="手续费 (Maker / Taker)">
                <span className={parseSignedDecimal(result.report.fees)?.n ? 'negative numeric' : 'numeric'}>
                  {parseSignedDecimal(result.report.fees)?.n ? `-${number(result.report.fees, 4)}` : '0.0000'} {resultQuote}
                </span>
                <span className="muted numeric">（M {number(result.report.total_maker_fees, 4)} / T {number(result.report.total_taker_fees, 4)}）</span>
              </Descriptions.Item>
              <Descriptions.Item label="资金费影响">
                <span className={fundingImpact?.tone === 'negative' ? 'negative numeric' : fundingImpact?.tone === 'positive' ? 'positive numeric' : 'numeric'}>
                  {fundingImpact?.text} {resultQuote}
                </span>
              </Descriptions.Item>
              <Descriptions.Item label="净已实现">
                <Pnl value={result.report.net_realized} /> {resultQuote}
              </Descriptions.Item>
              <Descriptions.Item label="期末未实现盈亏">
                <Pnl value={result.report.unrealized_pnl} /> {resultQuote}
              </Descriptions.Item>
              <Descriptions.Item label="成交与持仓名义价值">
                <span className="numeric">
                  成交 {result.report.fills} 笔（买 {result.report.buys} / 卖 {result.report.sells}）· 峰值 {compactNumber(result.report.peak_position_notional)} {resultQuote}
                </span>
              </Descriptions.Item>
              <Descriptions.Item label="期末状态">
                <span className="numeric">
                  期末价 {positivePrice(result.report.final_price, true)} · 持仓 {quantity(result.report.final_position)}
                  {hasFinalPosition ? ` · 均价 ${positivePrice(result.report.final_entry_price, true)}` : ''}
                </span>
              </Descriptions.Item>
            </Descriptions>
          </Card>

          {result.sweep_rows && result.sweep_rows.length > 0 && (
            <Card title={`参数组合扫描结果（共 ${result.sweep_rows.length} 组）`} className="backtest-breakdown-card">
              <Table<MartingaleSweepRow>
                size="small"
                pagination={{ pageSize: 10 }}
                rowKey={(row) => `${row.price_deviation_pct}-${row.step_scale}-${row.volume_scale}-${row.take_profit_pct}`}
                dataSource={result.sweep_rows}
                scroll={{ x: true }}
                columns={[
                  { title: '初始间距%', dataIndex: 'price_deviation_pct', key: 'dev', render: (v: string) => compactNumber(v) },
                  { title: '间距倍数', dataIndex: 'step_scale', key: 'step', render: (v: string) => compactNumber(v) },
                  { title: '金额倍数', dataIndex: 'volume_scale', key: 'vol', render: (v: string) => compactNumber(v) },
                  { title: '止盈%', dataIndex: 'take_profit_pct', key: 'tp', render: (v: string) => compactNumber(v) },
                  {
                    title: '净收益',
                    key: 'net_total',
                    sorter: (a, b) => Number(a.report.net_total) - Number(b.report.net_total),
                    render: (_, row) => <Pnl value={row.report.net_total} compact />,
                  },
                  {
                    title: '收益率%',
                    key: 'return_pct',
                    sorter: (a, b) => Number(a.report.return_pct) - Number(b.report.return_pct),
                    render: (_, row) => `${compactNumber(row.report.return_pct)}%`,
                  },
                  {
                    title: '最大回撤%',
                    key: 'max_dd',
                    sorter: (a, b) => Number(a.report.max_drawdown_pct) - Number(b.report.max_drawdown_pct),
                    render: (_, row) => `${compactNumber(row.report.max_drawdown_pct)}%`,
                  },
                  {
                    title: '胜率%',
                    key: 'win_rate',
                    render: (_, row) => `${compactNumber(row.report.win_rate)}%`,
                  },
                  {
                    title: '止损次',
                    key: 'sl_hits',
                    render: (_, row) => row.report.stop_loss_hits,
                  },
                  {
                    title: '操作',
                    key: 'apply',
                    render: (_, row) => (
                      <Button
                        type="link"
                        size="small"
                        onClick={() => {
                          form.setFieldsValue({
                            price_deviation_pct: row.price_deviation_pct,
                            step_scale: row.step_scale,
                            volume_scale: row.volume_scale,
                            take_profit_pct: row.take_profit_pct,
                          });
                        }}
                      >
                        应用参数
                      </Button>
                    ),
                  },
                ]}
              />
            </Card>
          )}

          {result.trend_sweep_rows && result.trend_sweep_rows.length > 0 && (
            <Card title={`CTA 趋势参数扫描结果（共 ${result.trend_sweep_rows.length} 组）`} className="backtest-breakdown-card">
              <Table<TrendSweepRow>
                size="small"
                pagination={{ pageSize: 10 }}
                rowKey={(row) => `${row.primary_period}-${row.secondary_param}-${row.stop_atr_mult ?? 'none'}-${row.trailing_atr_mult ?? 'none'}`}
                dataSource={result.trend_sweep_rows}
                scroll={{ x: true }}
                columns={[
                  { title: '主周期', dataIndex: 'primary_period', key: 'primary' },
                  { title: '次参数', dataIndex: 'secondary_param', key: 'secondary', render: (v: string) => compactNumber(v) },
                  { title: '止损 ATR', dataIndex: 'stop_atr_mult', key: 'sl_atr', render: (v: string | null) => v ? compactNumber(v) : '关闭' },
                  { title: '吊灯 ATR', dataIndex: 'trailing_atr_mult', key: 'trail_atr', render: (v: string | null) => v ? compactNumber(v) : '关闭' },
                  {
                    title: '净收益',
                    key: 'net_total',
                    sorter: (a, b) => Number(a.report.net_total) - Number(b.report.net_total),
                    render: (_, row) => <Pnl value={row.report.net_total} compact />,
                  },
                  {
                    title: '收益率%',
                    key: 'return_pct',
                    sorter: (a, b) => Number(a.report.return_pct) - Number(b.report.return_pct),
                    render: (_, row) => `${compactNumber(row.report.return_pct)}%`,
                  },
                  {
                    title: '最大回撤%',
                    key: 'max_dd',
                    sorter: (a, b) => Number(a.report.max_drawdown_pct) - Number(b.report.max_drawdown_pct),
                    render: (_, row) => `${compactNumber(row.report.max_drawdown_pct)}%`,
                  },
                  {
                    title: '胜率%',
                    key: 'win_rate',
                    render: (_, row) => `${compactNumber(row.report.win_rate)}%`,
                  },
                  {
                    title: '止损次',
                    key: 'sl_hits',
                    render: (_, row) => row.report.stop_loss_hits,
                  },
                  {
                    title: '操作',
                    key: 'apply',
                    render: (_, row) => (
                      <Button
                        type="link"
                        size="small"
                        onClick={() => {
                          const curTpl = form.getFieldValue('template') as TrendTemplateConfig | undefined;
                          const nextTpl: TrendTemplateConfig = curTpl?.template === 'dual_ema'
                            ? { ...curTpl, fast_period: row.primary_period, slow_period: Math.round(Number(row.secondary_param)) }
                            : curTpl?.template === 'supertrend'
                              ? { ...curTpl, atr_period: row.primary_period, multiplier: row.secondary_param }
                              : {
                                template: 'donchian',
                                entry_period: row.primary_period,
                                exit_period: Math.round(Number(row.secondary_param)),
                                filter_ema_period: curTpl?.template === 'donchian' ? curTpl.filter_ema_period : 100,
                              };
                          form.setFieldsValue({
                            template: nextTpl,
                            stop_atr_mult: row.stop_atr_mult,
                            trailing_atr_mult: row.trailing_atr_mult,
                          });
                        }}
                      >
                        应用参数
                      </Button>
                    ),
                  },
                ]}
              />
            </Card>
          )}

          <BacktestCharts
            curve={result.curve}
            quote={resultQuote}
            minPrice={executedRun?.minPrice ?? null}
            maxPrice={executedRun?.maxPrice ?? null}
            pausedAtMs={result.report.paused_at_ms}
          />
        </div>
      )}

      <Modal
        open={importModalOpen}
        destroyOnHidden
        title="导入策略配置"
        okText="确认导入"
        cancelText="取消"
        onOk={handleApplyImport}
        onCancel={() => {
          setImportModalOpen(false);
          setImportError(null);
        }}
      >
        <div className="backtest-preset-modal">
          <div className="backtest-preset-modal-actions">
            <input
              ref={fileInputRef}
              type="file"
              accept=".json,application/json"
              aria-label="选择策略 JSON 文件"
              style={{ display: 'none' }}
              onChange={event => void handleImportFileChange(event)}
            />
            <Button icon={<UploadOutlined />} onClick={() => fileInputRef.current?.click()}>
              选择 JSON 文件
            </Button>
            <span className="muted">支持导入网格、马丁格尔或 CTA 趋势 JSON 配置（最大 256 KB）</span>
          </div>
          <Input.TextArea
            value={importText}
            onChange={event => {
              setImportText(event.target.value);
              if (importError) setImportError(null);
            }}
            rows={10}
            placeholder="粘贴导出的策略 JSON，或点击上方选择 .json 文件"
            aria-label="策略配置 JSON 内容"
          />
          {importError && <Alert type="error" showIcon title={importError} />}
        </div>
      </Modal>
    </div>
  );
}
