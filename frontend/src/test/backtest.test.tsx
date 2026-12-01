import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createMemoryRouter, RouterProvider } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type * as Antd from 'antd';
import type * as Api from '../lib/api';
import type * as Queries from '../lib/queries';
import { percentToDecimalRate } from '../lib/decimal';
import { formatFundingImpact } from '../lib/backtest';
import * as exportCsv from '../lib/exportCsv';
import type { BacktestResult, Pair } from '../lib/types';
import Backtest from '../pages/Backtest';
import PairConfig from '../pages/PairConfig';
import { ControlProvider } from '../components/Controls';
import { globalConfig, pair } from './fixtures';

const mocks = vi.hoisted(() => ({
  api: vi.fn(),
  post: vi.fn(),
  app: { modal: { confirm: vi.fn() }, message: { success: vi.fn(), error: vi.fn() } },
  pairs: [] as Pair[],
}));

vi.mock('antd', async importOriginal => {
  const antd = await importOriginal<typeof Antd>();
  return { ...antd, App: { useApp: () => mocks.app } };
});

vi.mock('../lib/api', async importOriginal => {
  const actual = await importOriginal<typeof Api>();
  return { ...actual, api: mocks.api, post: mocks.post };
});

vi.mock('../lib/queries', async importOriginal => {
  const actual = await importOriginal<typeof Queries>();
  return {
    ...actual,
    usePairs: () => ({ data: mocks.pairs, isPending: false, isFetching: false, error: null, dataUpdatedAt: Date.now() }),
    useLiveAccounts: () => ({ accounts: [], stale: false, error: null }),
  };
});

function sampleResult(overrides: Partial<BacktestResult> = {}): BacktestResult {
  return {
    symbol: 'SOLUSDC',
    strategy_type: 'grid',
    direction: 'LONG',
    interval: '5m',
    days: 7,
    capital: '1000',
    maker_fee_rate: '0.0002',
    taker_fee_rate: '0.0005',
    slippage_bps: '2',
    funding_rate_8h: '0',
    start_ms: 1_700_000_000_000,
    end_ms: 1_700_060_000_000,
    tick_size: '0.01',
    step_size: '0.01',
    min_qty: '0.01',
    min_notional: '5',
    cached_klines: false,
    warnings: [],
    report: {
      candles: 2016,
      fills: 42,
      buys: 22,
      sells: 20,
      realized_pnl: '36.5000',
      fees: '1.2500',
      funding: '0.4500',
      net_realized: '34.8000',
      unrealized_pnl: '2.1000',
      net_total: '36.9000',
      return_pct: '3.69',
      max_drawdown: '8.4000',
      max_drawdown_pct: '0.84',
      peak_position_notional: '450.00',
      avg_position_notional: '210.00',
      final_position: '1.5',
      final_entry_price: '140.0000',
      final_price: '141.40',
      paused_at_ms: null,
      pause_reason: null,
      win_rate: '62.5',
      profit_factor: '1.85',
      rounds_or_trades: 16,
      stop_loss_hits: 0,
      total_maker_fees: '1.0500',
      total_taker_fees: '0.2000',
      buy_hold_return_pct: '1.00',
      buy_hold_max_drawdown_pct: '1.43',
    },
    curve: [
      { time_ms: 1_700_000_000_000, price: '140.00', net_total: '0', realized_net: '0', unrealized_pnl: '0', drawdown: '0', drawdown_pct: '0', position_notional: '0' },
      { time_ms: 1_700_030_000_000, price: '138.00', net_total: '-4.2', realized_net: '1.0', unrealized_pnl: '-5.2', drawdown: '8.4', drawdown_pct: '0.84', position_notional: '300' },
      { time_ms: 1_700_060_000_000, price: '141.40', net_total: '36.9', realized_net: '34.8', unrealized_pnl: '2.1', drawdown: '0', drawdown_pct: '0', position_notional: '212.1' },
    ],
    ...overrides,
  };
}

function renderBacktest(initialEntries: (string | { pathname: string; state?: unknown })[] = ['/backtest?symbol=SOLUSDC']) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const router = createMemoryRouter([
    { path: '/backtest', element: <Backtest /> },
    { path: '/pairs/:symbol/config', element: <PairConfig /> },
    { path: '/pairs/new', element: <PairConfig /> },
    { path: '/strategies/new', element: <PairConfig /> },
    { path: '/strategies/:id', element: <div>策略详情</div> },
    { path: '/', element: <div>总览</div> },
  ], { initialEntries });
  render(
    <QueryClientProvider client={client}>
      <ControlProvider pairs={mocks.pairs}>
        <RouterProvider router={router} />
      </ControlProvider>
    </QueryClientProvider>,
  );
  return router;
}

beforeEach(() => {
  vi.clearAllMocks();
  mocks.pairs = [pair('SOLUSDC'), pair('BTCUSDC')];
  mocks.api.mockImplementation((path: string) => {
    if (path.startsWith('/api/exchange/symbols?')) return Promise.resolve(['BTCUSDC', 'SOLUSDC']);
    if (path.startsWith('/api/exchange/symbol-preview?')) {
      return Promise.resolve({
        symbol: 'SOLUSDC',
        last_price: '141.40',
        mark_price: '141.40',
        tick_size: '0.01',
        step_size: '0.01',
        min_qty: '0.01',
        min_notional: '5',
      });
    }
    if (path === '/api/global/config') return Promise.resolve(globalConfig());
    return Promise.resolve({ ...pair('SOLUSDC').grid_config, post_only: true, config_version: 'v1' });
  });
});

describe('backtest helpers & UI', () => {
  it('converts percentage strings to exact decimal rates without floating point drift', () => {
    expect(percentToDecimalRate('0.02')).toBe('0.0002');
    expect(percentToDecimalRate('-0.015')).toBe('-0.00015');
    expect(percentToDecimalRate('0')).toBe('0');
    expect(percentToDecimalRate('10')).toBe('0.1');
    expect(percentToDecimalRate('bad')).toBeNull();
    expect(formatFundingImpact('0.4500')).toEqual({ text: '-0.4500', tone: 'negative' });
    expect(formatFundingImpact('-0.4500')).toEqual({ text: '+0.4500', tone: 'positive' });
    expect(formatFundingImpact('0')).toEqual({ text: '0.00', tone: 'neutral' });
  });

  it('submits backtest request with readOnly and 95s timeout, renders metrics, warnings, pause chip, and synced charts', async () => {
    mocks.post.mockResolvedValueOnce(sampleResult({
      cached_klines: true,
      warnings: ['本次回放没有任何成交'],
      report: {
        ...sampleResult().report,
        paused_at_ms: 1_700_030_000_000,
        pause_reason: '持仓名义价值达到上限',
      },
    }));

    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();
    const runBtn = await screen.findByRole('button', { name: /运行回测/ });
    expect(screen.queryByLabelText('Taker 费率（%）')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('滑点 (bps)')).not.toBeInTheDocument();
    await waitFor(() => expect(screen.getByLabelText('网格间距')).toHaveValue('0.1'));
    await user.click(runBtn);

    await waitFor(() => expect(mocks.post).toHaveBeenCalledTimes(1));
    expect(mocks.post).toHaveBeenCalledWith(
      '/api/backtest',
      expect.objectContaining({
        symbol: 'SOLUSDC',
        direction: 'LONG',
        grid_interval: '0.1',
        order_amount_usdc: '100',
        interval: '5m',
        days: 7,
        maker_fee_rate: '0.0002',
        funding_rate_8h: '0',
        capital: '1000',
      }),
      expect.objectContaining({ timeoutMs: 95_000, readOnly: true, signal: expect.any(AbortSignal) }),
    );

    const summary = await screen.findByRole('region', { name: '回测核心指标' });
    expect(mocks.post.mock.calls[0][1]).not.toHaveProperty('taker_fee_rate');
    expect(mocks.post.mock.calls[0][1]).not.toHaveProperty('slippage_bps');
    expect(within(summary).getByText('36.90')).toBeInTheDocument();
    expect(within(summary).getByText('8.40')).toBeInTheDocument();
    expect(within(summary).getByText('62.5%')).toBeInTheDocument();
    expect(within(summary).getByText('1%')).toBeInTheDocument();
    expect(screen.getByText('命中行情缓存')).toBeInTheDocument();
    expect(screen.getByText('Maker 0.02% · 8h 资金费率 0%')).toBeInTheDocument();
    expect(screen.getByText(/于 .* 暂停：持仓名义价值达到上限/)).toBeInTheDocument();
    expect(screen.getByText('本次回放没有任何成交')).toBeInTheDocument();
    expect(screen.getByText('-0.4500 USDC')).toBeInTheDocument();

    const netSvg = screen.getByRole('img', { name: '净收益曲线图' });
    expect(screen.getByRole('img', { name: '回撤曲线图' })).toBeInTheDocument();
    expect(screen.getByRole('img', { name: '标的价格走势图' })).toBeInTheDocument();

    netSvg.focus();
    fireEvent.keyDown(netSvg, { key: 'ArrowRight' });
    expect(await screen.findByText('当前回撤')).toBeInTheDocument();
  });

  it('blocks submission client-side when estimated klines exceed 45,000', async () => {
    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();

    await user.click(screen.getByLabelText('K 线周期'));
    await user.click(await screen.findByText('1 分钟'));
    await user.click(screen.getByRole('button', { name: '90天' }));
    await user.click(screen.getByRole('button', { name: /运行回测/ }));

    expect(await screen.findByText(/超出 45,000 上限/)).toBeInTheDocument();
    expect(mocks.post).not.toHaveBeenCalled();
  });

  it('aborts an in-flight backtest request when clicking 取消', async () => {
    let capturedSignal: AbortSignal | undefined;
    mocks.post.mockImplementationOnce((_path: string, _body: unknown, init?: { signal?: AbortSignal }) => {
      capturedSignal = init?.signal;
      return new Promise(() => {});
    });

    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();
    await waitFor(() => expect(screen.getByLabelText('网格间距')).toHaveValue('0.1'));
    await user.click(screen.getByRole('button', { name: /运行回测/ }));

    const cancelBtn = await screen.findByRole('button', { name: /取消/ });
    expect(capturedSignal?.aborted).toBe(false);
    await user.click(cancelBtn);
    expect(capturedSignal?.aborted).toBe(true);
  });

  it('imports strategy parameters when choosing an existing pair from the dropdown', async () => {
    const btc = pair('BTCUSDC');
    btc.grid_config = {
      ...btc.grid_config,
      direction: 'SHORT',
      grid_interval: '250',
      order_amount_usdc: '300',
      buy_window: 4,
      sell_window: 6,
    };
    mocks.pairs = [pair('SOLUSDC'), btc];

    renderBacktest(['/backtest']);
    const user = userEvent.setup();
    const importer = await screen.findByRole('combobox', { name: '导入已有策略参数' });
    await user.click(importer);
    await user.click(await screen.findByText('BTCUSDC · 网格 · 做空'));

    await waitFor(() => expect(screen.getByLabelText('网格间距')).toHaveValue('250'));
    expect(screen.getByLabelText('每格金额（报价资产）')).toHaveValue('300');
    expect(screen.getByLabelText('买单窗口')).toHaveValue('4');
    expect(screen.getByLabelText('卖单窗口')).toHaveValue('6');
  });

  it('navigates from PairConfig 回测当前参数 button with prefilled strategy config', async () => {
    const router = renderBacktest(['/pairs/SOLUSDC/config']);
    const user = userEvent.setup();
    const quickBtn = await screen.findByRole('button', { name: /回测当前参数/ });
    await waitFor(() => expect(quickBtn).toBeEnabled());
    await user.click(quickBtn);

    await waitFor(() => expect(router.state.location.pathname).toBe('/backtest'));
    expect(await screen.findByRole('heading', { name: '策略回测' })).toBeInTheDocument();
    expect(screen.getByLabelText('网格间距')).toHaveValue('0.1');
    expect(screen.getByLabelText('每格金额（报价资产）')).toHaveValue('100');
  });

  it('switches to Martingale backtest, submits martingale_config + sweep, and applies a sweep row', async () => {
    const baseReport = sampleResult().report;
    mocks.post.mockResolvedValueOnce(sampleResult({
      strategy_type: 'martingale',
      sweep_rows: [{
        price_deviation_pct: '2.0',
        step_scale: '1.5',
        volume_scale: '2.0',
        take_profit_pct: '1.8',
        report: { ...baseReport, net_total: '88.50', return_pct: '8.85', stop_loss_hits: 1 },
      }],
    }));

    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();
    await user.click(await screen.findByText('马丁格尔（DCA加仓）'));
    await waitFor(() => expect(screen.getByLabelText('首单金额')).toBeInTheDocument());
    await user.click(screen.getByRole('switch', { name: /开启多参数组合扫描/ }));
    await user.click(screen.getByRole('button', { name: /运行回测/ }));

    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/backtest',
      expect.objectContaining({
        strategy_type: 'martingale',
        taker_fee_rate: '0.0005',
        slippage_bps: '2',
        martingale_config: expect.objectContaining({
          base_order_usdc: '100',
          trend_ema_filter: { interval: '1h', period: 50 },
          stop_loss_cooldown_bars: 4,
        }),
        martingale_sweep: expect.objectContaining({ price_deviation_pct: ['1.0', '1.5', '2.0'] }),
      }),
      expect.anything(),
    ));

    expect(await screen.findByText('参数组合扫描结果（共 1 组）')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /应用参数/ }));
    expect(screen.getByLabelText('止盈比例 (%)')).toHaveValue('1.8');
  }, 15000);

  it('switches to CTA Trend backtest, submits trend_config + trend_sweep, and applies a sweep row', async () => {
    const baseReport = sampleResult().report;
    mocks.post.mockResolvedValueOnce(sampleResult({
      strategy_type: 'trend',
      trend_sweep_rows: [{
        primary_period: 14,
        secondary_param: '7',
        stop_atr_mult: '2.0',
        trailing_atr_mult: '3.0',
        report: { ...baseReport, net_total: '142.30', return_pct: '14.23', stop_loss_hits: 0 },
      }],
    }));

    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();
    await user.click(await screen.findByText('CTA 趋势'));
    await waitFor(() => expect(screen.getByText('CTA 趋势信号与定仓设定')).toBeInTheDocument());
    expect(screen.queryByLabelText('Maker 费率（%）')).not.toBeInTheDocument();
    await user.click(screen.getByRole('switch', { name: /开启 CTA 参数扫描/ }));
    await user.click(screen.getByRole('button', { name: /运行回测/ }));

    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/backtest',
      expect.objectContaining({
        strategy_type: 'trend',
        taker_fee_rate: '0.0005',
        slippage_bps: '2',
        trend_config: expect.objectContaining({
          template: expect.objectContaining({ template: 'donchian', entry_period: 20 }),
          adx_filter: { period: 14, min_adx: '20' },
        }),
        trend_sweep: expect.objectContaining({
          primary_periods: [14, 20, 30],
        }),
      }),
      expect.anything(),
    ));

    expect(await screen.findByText('CTA 趋势参数扫描结果（共 1 组）')).toBeInTheDocument();
    expect(mocks.post.mock.calls[0][1]).not.toHaveProperty('maker_fee_rate');
    await user.click(screen.getByRole('button', { name: /应用参数/ }));
    expect(screen.getByLabelText('突破入场周期')).toHaveValue('14');
    expect(screen.getByLabelText('初始止损 ATR')).toHaveValue('2');
  }, 15000);

  it('exports current strategy preset as JSON and copies preset JSON', async () => {
    let downloadedBlob: Blob | null = null;
    let downloadedName = '';
    const downloadSpy = vi.spyOn(exportCsv, 'downloadBlob').mockImplementation((blob, filename) => {
      downloadedBlob = blob;
      downloadedName = filename;
    });
    const copySpy = vi.spyOn(exportCsv, 'copyText').mockResolvedValue(true);

    try {
      renderBacktest(['/backtest?symbol=SOLUSDC']);
      const user = userEvent.setup();
      await user.click(await screen.findByText('马丁格尔（DCA加仓）'));
      await waitFor(() => expect(screen.getByLabelText('首单金额')).toBeInTheDocument());

      await user.click(screen.getByRole('button', { name: /导出策略/ }));
      expect(downloadSpy).toHaveBeenCalledTimes(1);
      expect(downloadedName).toMatch(/^backtest-SOLUSDC-martingale-\d{8}-\d{6}\.json$/);
      expect(downloadedBlob).not.toBeNull();
      const exportedText = await new Promise<string>((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(String(reader.result ?? ''));
        reader.onerror = () => reject(reader.error);
        reader.readAsText(downloadedBlob!);
      });
      const exported = JSON.parse(exportedText);
      expect(exported.schema_version).toBe(1);
      expect(exported.strategy_type).toBe('martingale');
      expect(exported.symbol).toBe('SOLUSDC');
      expect(exported.martingale_config.trend_ema_filter).toEqual({ interval: '1h', period: 50 });
      expect(exported.martingale_config.stop_loss_cooldown_bars).toBe(4);
      expect(mocks.app.message.success).toHaveBeenCalledWith('已导出策略配置 JSON');

      await user.click(screen.getByRole('button', { name: /复制 JSON/ }));
      await waitFor(() => expect(copySpy).toHaveBeenCalledTimes(1));
      const copied = JSON.parse(copySpy.mock.calls[0][0]);
      expect(copied.martingale_config.price_deviation_pct).toBe('2.0');
      expect(mocks.app.message.success).toHaveBeenCalledWith('已复制策略配置 JSON');
    } finally {
      downloadSpy.mockRestore();
      copySpy.mockRestore();
    }
  }, 15000);

  it('imports strategy preset via JSON paste or file upload and rejects invalid JSON inline', async () => {
    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();

    await user.click(await screen.findByRole('button', { name: /导入策略/ }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('导入策略配置')).toBeInTheDocument();

    const textarea = within(dialog).getByLabelText('策略配置 JSON 内容');
    await user.type(textarea, '{{broken');
    await user.click(within(dialog).getByRole('button', { name: /确认导入/ }));
    expect(await within(dialog).findByText(/JSON 语法解析失败/)).toBeInTheDocument();

    const filePayload = JSON.stringify({
      schema_version: 1,
      strategy_type: 'martingale',
      symbol: 'ETHUSDC',
      backtest: { interval: '1h', days: 90, capital: '1000' },
      martingale_config: {
        direction: 'LONG',
        base_order_usdc: '40',
        safety_order_usdc: '40',
        max_safety_orders: 5,
        price_deviation_pct: '2.0',
        step_scale: '1.3',
        volume_scale: '1.25',
        active_safety_window: 3,
        take_profit_pct: '1.5',
        trailing_tp_callback_pct: null,
        stop_loss_pct: '22',
        stop_after_stop_loss: true,
        auto_restart: true,
        entry_rsi: null,
        trend_ema_filter: { interval: '1h', period: 50 },
        stop_loss_cooldown_bars: 6,
        base_order_type: 'MARKET',
        post_only_safety: true,
        max_position_usdc: null,
        min_liquidation_distance_pct: null,
      },
    });
    const file = new File([filePayload], 'eth-martingale.json', { type: 'application/json' });
    Object.assign(file, { text: () => Promise.resolve(filePayload) });
    const fileInput = within(dialog).getByLabelText('选择策略 JSON 文件');
    await user.upload(fileInput, file);
    await waitFor(() => expect(textarea).toHaveValue(filePayload));

    await user.click(within(dialog).getByRole('button', { name: /确认导入/ }));

    expect(await screen.findByLabelText('首单金额')).toHaveValue('40');
    expect(screen.getByLabelText('止损冷却根数')).toHaveValue('6');
    expect(screen.getByLabelText('回测天数')).toHaveValue('90');
    expect(mocks.app.message.success).toHaveBeenCalledWith(expect.stringContaining('已导入策略配置：ETHUSDC · 马丁格尔'));
  }, 15000);

  it('creates a new strategy directly from Backtest parameters via /strategies/new', async () => {
    mocks.post.mockResolvedValueOnce({
      strategy_id: 'st_eth_new',
      symbol: 'ETHUSDC',
      strategy_type: 'martingale',
      direction: 'LONG',
    });

    const router = renderBacktest(['/backtest?symbol=ETHUSDC']);
    const user = userEvent.setup();
    await user.click(await screen.findByText('马丁格尔（DCA加仓）'));
    const baseOrderInput = await screen.findByLabelText('首单金额');
    await user.clear(baseOrderInput);
    await user.type(baseOrderInput, '55');

    await user.click(screen.getByRole('button', { name: /添加为策略/ }));
    await waitFor(() => expect(router.state.location.pathname).toBe('/strategies/new'));
    expect(await screen.findByText(/已从策略回测带入参数/)).toBeInTheDocument();
    expect(screen.getByLabelText(/首单金额/)).toHaveValue('55');

    await user.click(screen.getByRole('button', { name: '保存并添加' }));
    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/strategies',
      expect.objectContaining({
        symbol: 'ETHUSDC',
        strategy_type: 'martingale',
        direction: 'LONG',
        martingale_config: expect.objectContaining({
          base_order_usdc: '55',
          trend_ema_filter: { interval: '1h', period: 50 },
          stop_loss_cooldown_bars: 4,
        }),
      }),
    ));
    await waitFor(() => expect(router.state.location.pathname).toBe('/strategies/st_eth_new'));
  }, 15000);

  it('preserves custom grid_interval when jumping from Grid Backtest to /strategies/new', async () => {
    const router = renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();
    const intervalInput = await screen.findByLabelText('网格间距');
    await user.clear(intervalInput);
    await user.type(intervalInput, '2.5');

    await user.click(screen.getByRole('button', { name: /添加为策略/ }));
    await waitFor(() => expect(router.state.location.pathname).toBe('/strategies/new'));
    expect(await screen.findByText(/已从策略回测带入参数/)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByLabelText('网格间距')).toHaveValue('2.5'));
  }, 15000);

  it('preserves CTA Trend signal kline_interval when backtest.interval differs on preset import', async () => {
    mocks.post.mockResolvedValueOnce(sampleResult({
      strategy_type: 'trend',
      direction: 'BOTH',
      interval: '4h',
      days: 90,
    }));

    renderBacktest(['/backtest?symbol=SOLUSDC']);
    const user = userEvent.setup();

    await user.click(await screen.findByRole('button', { name: /导入策略/ }));
    const dialog = await screen.findByRole('dialog');
    const trendPreset = JSON.stringify({
      schema_version: 1,
      strategy_type: 'trend',
      symbol: 'SOLUSDC',
      backtest: { interval: '1h', days: 90, capital: '1000' },
      trend_config: {
        direction: 'BOTH',
        kline_interval: '4h',
        template: { template: 'donchian', entry_period: 20, exit_period: 10, filter_ema_period: 50 },
        sizing: { mode: 'fixed_risk_atr', risk_usdc: '15', atr_period: 14, stop_atr_mult: '2.5', max_position_usdc: '1200' },
        atr_period: 14,
        stop_atr_mult: '2.5',
        trailing_activation_pct: '2.0',
        trailing_callback_pct: '1.8',
        trailing_atr_mult: null,
        sl_update_debounce_pct: '0.3',
        max_position_usdc: '1200',
        min_liquidation_distance_pct: '20',
        adx_filter: { period: 14, min_adx: '22' },
      },
    });
    const file = new File([trendPreset], 'sol-trend.json', { type: 'application/json' });
    Object.assign(file, { text: () => Promise.resolve(trendPreset) });
    await user.upload(within(dialog).getByLabelText('选择策略 JSON 文件'), file);
    await waitFor(() => expect(within(dialog).getByLabelText('策略配置 JSON 内容')).toHaveValue(trendPreset));
    await user.click(within(dialog).getByRole('button', { name: /确认导入/ }));

    expect(mocks.app.message.success).toHaveBeenCalledWith(expect.stringContaining('已导入策略配置：SOLUSDC · 唐奇安突破'));
    expect(screen.getByRole('button', { name: '180天' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '3年' }));
    expect(screen.getByLabelText('回测天数')).toHaveValue('1095');
    await user.click(screen.getByRole('button', { name: '90天' }));
    await user.click(await screen.findByRole('button', { name: /运行回测/ }));

    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/backtest',
      expect.objectContaining({
        symbol: 'SOLUSDC',
        strategy_type: 'trend',
        direction: 'BOTH',
        interval: '4h',
        days: 90,
        trend_config: expect.objectContaining({
          direction: 'BOTH',
          kline_interval: '4h',
        }),
      }),
      expect.anything(),
    ));
  }, 15000);
});
