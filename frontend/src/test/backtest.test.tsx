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
    direction: 'LONG',
    interval: '5m',
    days: 7,
    capital: '1000',
    maker_fee_rate: '0.0002',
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
    expect(within(summary).getByText('36.90')).toBeInTheDocument();
    expect(within(summary).getByText('8.40')).toBeInTheDocument();
    expect(within(summary).getByText('42 笔')).toBeInTheDocument();
    expect(screen.getByText('命中行情缓存')).toBeInTheDocument();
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
    await user.click(await screen.findByText('BTCUSDC · 做空'));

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
});
