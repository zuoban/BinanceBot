import { useEffect, useMemo, useRef, useState } from 'react';
import { useLocation, useSearchParams } from 'react-router-dom';
import { Alert, Button, Card, Col, Descriptions, Empty, Form, InputNumber, Row, Segmented, Select, Space } from 'antd';
import { ExperimentOutlined, PauseCircleOutlined, PlayCircleOutlined, StopOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { api, post } from '../lib/api';
import {
  BACKTEST_DAY_PRESETS,
  BACKTEST_INTERVAL_OPTIONS,
  MAX_WEB_BACKTEST_CANDLES,
  MAX_WEB_BACKTEST_DAYS,
  buildBacktestPrefillFromGrid,
  estimateBacktestCandles,
  formatFundingImpact,
  type BacktestRoutePrefill,
} from '../lib/backtest';
import { parseSignedDecimal, percentToDecimalRate } from '../lib/decimal';
import { compactNumber, number, positiveDecimalText, positivePrice, quantity, time } from '../lib/format';
import {
  MAX_CONFIG_NOTIONAL_OR_PRICE,
  defaultGridInterval,
  exceeds,
  gridIntervalError,
  isPositiveDecimal,
  orderAmountError,
  priceRangeError,
} from '../lib/gridPreview';
import { quoteAsset } from '../lib/portfolio';
import { usePairs } from '../lib/queries';
import type { BacktestRequest, BacktestResult, GridConfig, Pair } from '../lib/types';
import { useDocumentTitle } from '../lib/documentTitle';
import { BacktestCharts } from '../components/BacktestCharts';
import { DirectionTag, PageBreadcrumb, PageTitle, Pnl, SignalChip } from '../components/Common';
import { ErrorNotice } from '../components/ErrorNotice';

type PositionPolicy = 'limit' | 'pause' | 'cancel_opening';

interface BacktestFormValues {
  symbol?: string;
  direction: GridConfig['direction'];
  interval: string;
  days: number;
  grid_interval: string;
  order_amount_usdc: string;
  buy_window: number;
  sell_window: number;
  capital: string;
  maker_fee_pct: string;
  funding_rate_pct: string;
  min_price: string | null;
  max_price: string | null;
  max_position_usdc: string | null;
  max_position_policy: PositionPolicy;
}

const DEFAULT_VALUES: BacktestFormValues = {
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
  funding_rate_pct: '0',
  min_price: null,
  max_price: null,
  max_position_usdc: '1000',
  max_position_policy: 'pause',
};

const directionOptions = [
  { value: 'LONG', label: '做多 · 买入开仓 / 卖出平仓' },
  { value: 'SHORT', label: '做空 · 卖出开仓 / 买入平仓' },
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
  return {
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
  };
}

export default function Backtest() {
  useDocumentTitle('策略回测 · Grid Console');
  const [form] = Form.useForm<BacktestFormValues>();
  const location = useLocation();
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
  const runSeq = useRef(0);

  const [running, setRunning] = useState(false);
  const [runError, setRunError] = useState<Error | null>(null);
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
      form.setFieldsValue(formValuesFromPrefill(buildBacktestPrefillFromGrid(matched.grid_config)));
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
    () => (pairs.data ?? []).map((pair: Pair) => ({ value: pair.symbol, label: `${pair.symbol} · ${pair.grid_config.direction === 'SHORT' ? '做空' : '做多'}` })),
    [pairs.data],
  );

  const estimatedCandles = useMemo(
    () => (watchedDays != null ? estimateBacktestCandles(watchedInterval, Number(watchedDays)) : null),
    [watchedInterval, watchedDays],
  );
  const exceedsCandleLimit = estimatedCandles !== null && estimatedCandles > MAX_WEB_BACKTEST_CANDLES;

  const importPairConfig = (symbolToImport: string) => {
    const matched = pairs.data?.find(pair => pair.symbol === symbolToImport);
    if (!matched) return;
    customInterval.current = true;
    appliedSymbol.current = matched.symbol;
    form.setFieldsValue(formValuesFromPrefill(buildBacktestPrefillFromGrid(matched.grid_config)));
    void form.validateFields().catch(() => {});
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
    const fundingRate8h = percentToDecimalRate(values.funding_rate_pct);
    if (makerFeeRate === null || fundingRate8h === null) return;

    activeController.current?.abort();
    const controller = new AbortController();
    activeController.current = controller;
    const seq = ++runSeq.current;
    setRunning(true);
    setRunError(null);

    const req: BacktestRequest = {
      symbol,
      direction: values.direction,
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
      setExecutedRun({ data: response, minPrice: req.min_price, maxPrice: req.max_price });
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
        description="基于币安公开历史 K 线离线回放网格参数，不读写交易账户与数据库"
        extra={pairImportOptions.length > 0 && (
          <Select<string>
            className="backtest-import-select"
            placeholder="导入已有策略参数"
            aria-label="导入已有策略参数"
            options={pairImportOptions}
            onSelect={importPairConfig}
            value={undefined}
          />
        )}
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
          if ('max_position_policy' in changed) {
            void form.validateFields(['max_position_usdc']).catch(() => {});
          }
        }}
      >
        <div className="backtest-form-grid">
          <Card title="标的与回测周期">
            <Row gutter={[16, 16]}>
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
                  <Select options={directionOptions} />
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

          <Card title="网格与回放设定">
            <Row gutter={[16, 16]}>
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
              <Col xs={24} sm={8}>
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
              <Col xs={12} sm={8}>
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
              <Col xs={12} sm={8}>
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

        <Card title="可选价格范围与仓位上限" className="backtest-limits-card">
          <Row gutter={[16, 16]} align="top">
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
            <Col xs={24} sm={12} md={6}>
              <Form.Item
                name="max_position_usdc"
                label="最大持仓名义价值"
                dependencies={['max_position_policy']}
                rules={[({ getFieldValue }) => ({
                  validator: (_, value) => {
                    const policy = getFieldValue('max_position_policy') as PositionPolicy | undefined;
                    if (policy === 'pause' || policy === 'cancel_opening') {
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
            <Col xs={24} sm={12} md={6}>
              <Form.Item name="max_position_policy" label="上限处理方式">
                <Segmented block options={policyOptions.map(o => ({ value: o.value, label: o.value === 'pause' ? '暂停' : o.value === 'limit' ? '限开仓' : '撤开仓' }))} />
              </Form.Item>
            </Col>
          </Row>
          <div className="backtest-run-bar">
            <span className="muted">
              {tickSize && stepSize ? `规则：tick ${tickSize} · step ${stepSize} · 最小金额 ${minNotional ?? '--'}` : '选择交易对后将自动读取币安合约精度规则'}
            </span>
            <Space wrap>
              {running && (
                <Button icon={<StopOutlined />} onClick={handleCancel}>取消</Button>
              )}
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
              <span className="backtest-summary-label">成交次数</span>
              <strong className="backtest-summary-value numeric">{result.report.fills.toLocaleString('en-US')} 笔</strong>
              <span className="backtest-summary-sub numeric">买 {result.report.buys} / 卖 {result.report.sells}</span>
            </div>
            <div className="backtest-summary-cell">
              <span className="backtest-summary-label">持仓名义价值</span>
              <strong className="backtest-summary-value numeric">
                {compactNumber(result.report.peak_position_notional)}
                {resultQuote && <small>{resultQuote}</small>}
              </strong>
              <span className="backtest-summary-sub numeric">峰值 / 平均 {compactNumber(result.report.avg_position_notional)}</span>
            </div>
          </section>

          <Card title="收益与期末拆解" className="backtest-breakdown-card">
            <Descriptions column={{ xs: 1, sm: 2, md: 3 }} size="small">
              <Descriptions.Item label="已实现盈亏">
                <Pnl value={result.report.realized_pnl} /> {resultQuote}
              </Descriptions.Item>
              <Descriptions.Item label="手续费">
                <span className={parseSignedDecimal(result.report.fees)?.n ? 'negative numeric' : 'numeric'}>
                  {parseSignedDecimal(result.report.fees)?.n ? `-${number(result.report.fees, 4)}` : '0.0000'} {resultQuote}
                </span>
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
              <Descriptions.Item label="期末状态">
                <span className="numeric">
                  期末价 {positivePrice(result.report.final_price, true)} · 持仓 {quantity(result.report.final_position)}
                  {hasFinalPosition ? ` · 均价 ${positivePrice(result.report.final_entry_price, true)}` : ''}
                </span>
              </Descriptions.Item>
            </Descriptions>
          </Card>

          <BacktestCharts
            curve={result.curve}
            quote={resultQuote}
            minPrice={executedRun?.minPrice ?? null}
            maxPrice={executedRun?.maxPrice ?? null}
            pausedAtMs={result.report.paused_at_ms}
          />
        </div>
      )}
    </div>
  );
}
