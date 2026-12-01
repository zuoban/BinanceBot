import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createMemoryRouter, RouterProvider } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { StrategyTypeTag } from '../components/Common';
import { filterAndSortOverviewEntries } from '../components/OverviewSections';
import { StrategyCard } from '../components/StrategyCard';
import { strategySecondaryItems } from '../components/StrategyMenu';
import { routeSymbol } from '../components/CommandPalette';
import { defaultMartingaleConfig } from '../lib/martingalePreview';
import { defaultTrendConfig } from '../lib/trendPreview';
import Shell from '../components/Shell';
import PairConfig from '../pages/PairConfig';
import PairDetail from '../pages/PairDetail';
import { pairPath, pairRoute, strategyKey, strategyRoute } from '../lib/api';
import type * as Antd from 'antd';
import type * as Api from '../lib/api';
import type * as Queries from '../lib/queries';
import type * as Types from '../lib/types';
import { pair, snapshot, summarySnapshot } from './fixtures';

const mocks = vi.hoisted(() => {
  const confirm = vi.fn(), success = vi.fn(), error = vi.fn();
  const pairsState: { items: Types.Pair[] | null } = { items: null };
  const snapshotState: { item: Types.Snapshot | null } = { item: null };
  return { confirm, success, error, api: vi.fn(), post: vi.fn(), pairsState, snapshotState, app: { modal: { confirm }, message: { success, error } } };
});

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
  const fixtures = await vi.importActual<typeof import('./fixtures')>('./fixtures');
  const strategy = {
    ...fixtures.pair('SOLUSDC'),
    strategy_id: 'st_solusdc01',
    strategy_type: 'grid' as const,
    strategy_name: 'SOL 主力网格',
    position_side: 'LONG',
  };
  const strategySnapshot = {
    ...fixtures.snapshot('SOLUSDC'),
    strategy_id: 'st_solusdc01',
    strategy_type: 'grid' as const,
    strategy_name: 'SOL 主力网格',
    position_side: 'LONG',
  };
  return {
    ...actual,
    usePairs: () => ({ data: mocks.pairsState.items ?? [strategy], isFetching: false, isPending: false, dataUpdatedAt: Date.now(), error: null, refetch: vi.fn() }),
    useLiveAccounts: () => ({ accounts: [], stale: false, error: null }),
    usePairSnapshot: () => ({ data: mocks.snapshotState.item ?? strategySnapshot, isPending: false, stale: false, live: true, dataUpdatedAt: Date.now(), error: null, refetch: vi.fn() }),
  };
});
vi.mock('../components/Charts', () => ({ DepthChart: () => null, HourlyChart: () => null }));
vi.mock('../components/Controls', () => ({ ControlProvider: ({ children }: { children: React.ReactNode }) => children, PairControls: () => null, useControls: () => ({ busy: new Set<string>(), pending: {}, results: {}, clearResult: vi.fn(), run: vi.fn() }) }));
vi.mock('../components/ThemeSwitch', () => ({ ThemeSwitch: () => null, ThemeSegmented: () => null, themeLabels: { system: '跟随系统', light: '浅色', dark: '深色' } }));

beforeEach(() => {
  vi.clearAllMocks();
  mocks.pairsState.items = null;
  mocks.snapshotState.item = null;
});

describe('multi-strategy Phase 1A UI', () => {
  it('renders StrategyTypeTag with icon and text', () => {
    const { container } = render(<StrategyTypeTag type="grid" />);
    expect(screen.getByText('网格')).toBeInTheDocument();
    expect(container.querySelector('.anticon-table')).toBeInTheDocument();
  });

  it('prefers /api/strategies and /strategies/:id when strategy_id is present and falls back to pairs', () => {
    const withId = { ...pair('SOLUSDC'), strategy_id: 'st_solusdc01' };
    const legacy = pair('SOLUSDC');
    expect(strategyKey(withId)).toBe('st_solusdc01');
    expect(strategyKey(legacy)).toBe('SOLUSDC');
    expect(pairPath(withId, 'status')).toBe('/api/strategies/st_solusdc01/status');
    expect(pairPath(legacy, 'status')).toBe('/api/pairs/SOLUSDC/status');
    expect(strategyRoute(withId)).toBe('/strategies/st_solusdc01');
    expect(strategyRoute(withId, true)).toBe('/strategies/st_solusdc01/config');
    expect(strategyRoute(legacy)).toBe(pairRoute('SOLUSDC'));
    expect(routeSymbol('/strategies/st_solusdc01/config')).toBe('st_solusdc01');
    expect(routeSymbol('/strategies/new')).toBeUndefined();
  });

  it('resolves /strategies/:id details with StrategyTypeTag and deletes via /api/strategies/:id', async () => {
    mocks.confirm.mockResolvedValue(true);
    mocks.api.mockImplementation((path: string) => {
      if (path === '/api/global/config') return Promise.resolve({ version: 'global-v1', has_api_key: false, has_api_secret: false });
      if (path === '/api/strategies/st_solusdc01/config') return Promise.resolve({ ...pair('SOLUSDC').grid_config, config_version: 'cfg-v1' });
      return Promise.resolve('ok');
    });
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [
        { path: '/', element: <div>总览页面</div> },
        { path: '/strategies/:id', element: <PairDetail /> },
        { path: '/strategies/:id/config', element: <PairConfig /> },
      ],
    }], { initialEntries: ['/strategies/st_solusdc01'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    expect(await screen.findByRole('heading', { name: 'SOLUSDC' })).toBeInTheDocument();
    expect(screen.getByText('网格')).toBeInTheDocument();
    expect(screen.getByText(/SOL 主力网格/)).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: /策略参数/ }));
    await waitFor(() => expect(router.state.location.pathname).toBe('/strategies/st_solusdc01/config'));
    await waitFor(() => expect(screen.getByRole('button', { name: /删除策略/ })).toBeEnabled());
    await user.click(screen.getByRole('button', { name: /删除策略/ }));
    await waitFor(() => expect(mocks.api).toHaveBeenCalledWith(
      '/api/strategies/st_solusdc01',
      expect.objectContaining({ method: 'DELETE' }),
    ));
  });

  it('creates a strategy via POST /api/strategies and navigates to /strategies/:id', async () => {
    mocks.api.mockImplementation((path: string) => {
      if (path === '/api/global/config') return Promise.resolve({ version: 'global-v1', has_api_key: false, has_api_secret: false });
      if (path.startsWith('/api/exchange/symbols?')) return Promise.resolve(['SOLUSDC', 'ETHUSDT']);
      if (path.startsWith('/api/exchange/symbol-preview?')) return Promise.resolve({ symbol: 'ETHUSDT', last_price: '2500', mark_price: '2500', tick_size: '0.01', step_size: '0.001', min_qty: '0.001', min_notional: '5' });
      return Promise.resolve({});
    });
    mocks.post.mockResolvedValue({ strategy_id: 'st_ethnew0001', symbol: 'ETHUSDT', strategy_type: 'grid' });

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [
        { path: '/strategies/new', element: <PairConfig /> },
        { path: '/strategies/:id', element: <div data-testid="created-detail">详情页</div> },
      ],
    }], { initialEntries: ['/strategies/new'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    const user = userEvent.setup();
    const symbolSelect = await screen.findByLabelText('合约交易对');
    await waitFor(() => expect(symbolSelect).toBeEnabled());
    await user.click(symbolSelect);
    await user.type(symbolSelect, 'ETHUSDT');
    await user.click(await screen.findByTitle('ETHUSDT'));
    await user.click(screen.getByRole('button', { name: /保存并添加/ }));

    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/strategies',
      expect.objectContaining({ symbol: 'ETHUSDT', strategy_type: 'grid' }),
    ));
    await waitFor(() => expect(router.state.location.pathname).toBe('/strategies/st_ethnew0001'));
  }, 20000);
});

describe('same-symbol Hedge Mode multi-strategy UI', () => {
  it('resets PairConfig form and baseline when switching between same-symbol LONG and SHORT strategies', async () => {
    const longPair: Types.Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_long',
      strategy_type: 'grid',
      strategy_name: 'SOL 多头网格',
      position_side: 'LONG',
    };
    const shortPair: Types.Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_short',
      strategy_type: 'grid',
      strategy_name: 'SOL 空头网格',
      position_side: 'SHORT',
      grid_config: { ...pair('SOLUSDC').grid_config, direction: 'SHORT', order_amount_usdc: '250' },
    };
    mocks.pairsState.items = [longPair, shortPair];
    mocks.api.mockImplementation((path: string) => {
      if (path === '/api/global/config') return Promise.resolve({ version: 'global-v1', has_api_key: false, has_api_secret: false });
      if (path === '/api/strategies/st_sol_long/config') return Promise.resolve({ ...longPair.grid_config, config_version: 'cfg-long-v1' });
      if (path === '/api/strategies/st_sol_short/config') return Promise.resolve({ ...shortPair.grid_config, config_version: 'cfg-short-v1' });
      return Promise.resolve('ok');
    });
    mocks.post.mockResolvedValue({ ...shortPair.grid_config, order_amount_usdc: '300' });

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [{ path: '/strategies/:id/config', element: <PairConfig /> }],
    }], { initialEntries: ['/strategies/st_sol_long/config'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    const amountInput = await screen.findByLabelText('每格金额（报价资产）');
    await waitFor(() => expect(amountInput).toHaveValue('100'));

    await router.navigate('/strategies/st_sol_short/config');
    await waitFor(() => expect(screen.getByLabelText('每格金额（报价资产）')).toHaveValue('250'));

    const user = userEvent.setup();
    await user.clear(screen.getByLabelText('每格金额（报价资产）'));
    await user.type(screen.getByLabelText('每格金额（报价资产）'), '300');
    await user.click(screen.getByRole('button', { name: /保存并立即生效/ }));

    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/strategies/st_sol_short/config',
      expect.objectContaining({ baseline_version: 'cfg-short-v1', direction: 'SHORT', order_amount_usdc: '300' }),
    ));
  }, 20000);

  it('disables occupied direction leg and auto-selects SHORT when adding same-symbol opposite leg', async () => {
    const longPair: Types.Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_long',
      strategy_type: 'grid',
      strategy_name: 'SOL 主力网格',
      position_side: 'LONG',
    };
    mocks.pairsState.items = [longPair];
    mocks.api.mockImplementation((path: string) => {
      if (path === '/api/global/config') return Promise.resolve({ version: 'global-v1', has_api_key: false, has_api_secret: false });
      if (path.startsWith('/api/exchange/symbols?')) return Promise.resolve(['SOLUSDC', 'ETHUSDT']);
      if (path.startsWith('/api/exchange/symbol-preview?')) return Promise.resolve({ symbol: 'SOLUSDC', last_price: '100', mark_price: '100', tick_size: '0.01', step_size: '0.01', min_qty: '0.01', min_notional: '5' });
      return Promise.resolve({});
    });
    mocks.post.mockResolvedValue({ strategy_id: 'st_sol_short_new', symbol: 'SOLUSDC', strategy_type: 'grid' });

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [
        { path: '/strategies/new', element: <PairConfig /> },
        { path: '/strategies/:id', element: <div>新策略详情</div> },
      ],
    }], { initialEntries: ['/strategies/new'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    const user = userEvent.setup();
    const symbolSelect = await screen.findByLabelText('合约交易对');
    await waitFor(() => expect(symbolSelect).toBeEnabled());
    await user.click(symbolSelect);
    await user.type(symbolSelect, 'SOLUSDC');
    await user.click(await screen.findByTitle('SOLUSDC'));

    await waitFor(() => expect(screen.getByText(/做空 · 卖出开仓 \/ 买入平仓/)).toBeInTheDocument());
    await user.click(screen.getByLabelText('交易方向'));
    const occupiedOption = await screen.findByText(/做多 · 已被「SOL 主力网格」占用/);
    expect(occupiedOption.closest('.ant-select-item-option')).toHaveClass('ant-select-item-option-disabled');

    await user.click(screen.getByRole('button', { name: /保存并添加/ }));
    await waitFor(() => expect(mocks.post).toHaveBeenCalledWith(
      '/api/strategies',
      expect.objectContaining({ symbol: 'SOLUSDC', direction: 'SHORT', strategy_type: 'grid' }),
    ));
  }, 20000);
});

describe('Phase 3 Martingale UI', () => {
  it('renders Martingale StrategyTypeTag, Overview filter, StrategyMenu close_round, and StrategyCard metrics', () => {
    const { container } = render(<StrategyTypeTag type="martingale" />);
    expect(screen.getByText('马丁')).toBeInTheDocument();
    expect(container.querySelector('.anticon-fund')).toBeInTheDocument();

    const mgConfig = defaultMartingaleConfig('LONG');
    const gridEntry: Types.Overview['pairs'][number] = {
      scoped: true,
      mode: 'PAPER',
      snapshot: { ...summarySnapshot('SOLUSDC'), strategy_id: 'st_grid', strategy_type: 'grid' },
    };
    const mgEntry: Types.Overview['pairs'][number] = {
      scoped: true,
      mode: 'PAPER',
      snapshot: {
        ...summarySnapshot('BTCUSDC'),
        strategy_id: 'st_mg',
        strategy_type: 'martingale',
        martingale_config: mgConfig,
        martingale_state: {
          phase: 'active_round',
          round_id: 3,
          filled_safety_orders: 2,
          max_safety_orders: 5,
          base_entry_price: '60000',
          avg_entry_price: '59200',
          take_profit_price: '59910',
          stop_loss_price: '51000',
        },
      },
    };
    const counts = new Map<string, { buy: number; sell: number } | null>();
    expect(filterAndSortOverviewEntries([gridEntry, mgEntry], '', 'all', 'symbol', counts, 'martingale')).toHaveLength(1);
    expect(filterAndSortOverviewEntries([gridEntry, mgEntry], '', 'all', 'symbol', counts, 'grid')).toHaveLength(1);

    const mgPair: Types.Pair = {
      ...pair('BTCUSDC'),
      strategy_id: 'st_mg',
      strategy_type: 'martingale',
      martingale_config: mgConfig,
    };
    const menuKeys = strategySecondaryItems(mgPair, false).map(item => item.key);
    expect(menuKeys).toEqual(['close_round', 'cancel_all']);

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      path: '/',
      element: <StrategyCard entry={mgEntry} stale={false} buyCount={1} sellCount={0} />,
    }], { initialEntries: ['/'] });
    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    expect(screen.getByText('#3 · 2/5')).toBeInTheDocument();
    expect(screen.getByText(/轮次进行中/)).toBeInTheDocument();
  });

  it('renders PairDetail Martingale round progress card and pending next-round banner', async () => {
    const mgConfig = {
      ...defaultMartingaleConfig('LONG'),
      entry_rsi: { interval: '15m', period: 14, threshold: '35' },
    };
    const mgPair: Types.Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_mg',
      strategy_type: 'martingale',
      strategy_name: 'SOL 多头马丁',
      position_side: 'LONG',
      martingale_config: mgConfig,
    };
    mocks.pairsState.items = [mgPair];
    mocks.snapshotState.item = {
      ...snapshot('SOLUSDC'),
      strategy_id: 'st_sol_mg',
      strategy_type: 'martingale',
      strategy_name: 'SOL 多头马丁',
      position_side: 'LONG',
      martingale_config: mgConfig,
      martingale_state: {
        phase: 'trailing_take_profit',
        round_id: 7,
        base_entry_price: '100',
        avg_entry_price: '98.5',
        filled_safety_orders: 1,
        max_safety_orders: 5,
        take_profit_price: '99.7',
        stop_loss_price: '85',
        trailing_peak_price: '101.2',
        stop_order_algo_id: 998877,
        last_rsi: '32.4',
        last_trend_ema: '97.25',
        cooldown_remaining_bars: 2,
        pending_next_round_config: true,
      },
    };

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [{ path: '/strategies/:id', element: <PairDetail /> }],
    }], { initialEntries: ['/strategies/st_sol_mg'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    expect(await screen.findByText('马丁轮次进度 · #7')).toBeInTheDocument();
    expect(screen.getByText('追踪止盈激活')).toBeInTheDocument();
    expect(screen.getByText('1 / 5')).toBeInTheDocument();
    expect(screen.getByText(/已保存新梯队配置/)).toBeInTheDocument();
    expect(screen.getByText(/Algo #998877/)).toBeInTheDocument();
    expect(screen.getByText('97.2500')).toBeInTheDocument();
    expect(screen.getByText('2 根 K 线')).toBeInTheDocument();
  });
});

describe('Phase 4 CTA Trend UI', () => {
  it('renders Trend StrategyTypeTag, Overview filter, StrategyMenu close_round copy, and StrategyCard metrics', () => {
    const { container } = render(<StrategyTypeTag type="trend" />);
    expect(screen.getByText('趋势')).toBeInTheDocument();
    expect(container.querySelector('.anticon-line-chart')).toBeInTheDocument();

    const trConfig = defaultTrendConfig('BOTH');
    const gridEntry: Types.Overview['pairs'][number] = {
      scoped: true,
      mode: 'PAPER',
      snapshot: { ...summarySnapshot('SOLUSDC'), strategy_id: 'st_grid', strategy_type: 'grid' },
    };
    const trendEntry: Types.Overview['pairs'][number] = {
      scoped: true,
      mode: 'PAPER',
      snapshot: {
        ...summarySnapshot('ETHUSDC'),
        strategy_id: 'st_tr',
        strategy_type: 'trend',
        trend_config: trConfig,
        trend_state: {
          position_state: 'long',
          entry_price: '2500',
          stop_loss_price: '2420',
          trailing_stop_price: '2560',
          cooldown_remaining: 0,
          awaiting_post_resume_bar: false,
          last_signal: '突破上轨',
        },
      },
    };
    const counts = new Map<string, { buy: number; sell: number } | null>();
    expect(filterAndSortOverviewEntries([gridEntry, trendEntry], '', 'all', 'symbol', counts, 'trend')).toHaveLength(1);
    expect(filterAndSortOverviewEntries([gridEntry, trendEntry], '', 'all', 'symbol', counts, 'grid')).toHaveLength(1);

    const trPair: Types.Pair = {
      ...pair('ETHUSDC'),
      strategy_id: 'st_tr',
      strategy_type: 'trend',
      position_side: 'BOTH',
      trend_config: trConfig,
    };
    const menuItems = strategySecondaryItems(trPair, false);
    expect(menuItems.map(item => item.key)).toEqual(['close_round', 'cancel_all']);
    expect(menuItems[0].label).toBe('手动市价平仓');

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      path: '/',
      element: <StrategyCard entry={trendEntry} stale={false} buyCount={1} sellCount={0} />,
    }], { initialEntries: ['/'] });
    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    expect(screen.getByText('双向')).toBeInTheDocument();
    expect(screen.getByText(/唐奇安突破 \(1h\) · 持有净多/)).toBeInTheDocument();
    expect(screen.getByText(/损 2,560/)).toBeInTheDocument();
  });

  it('disables LONG/SHORT directions when a BOTH CTA strategy already occupies the symbol', async () => {
    const bothPair: Types.Pair = {
      ...pair('ETHUSDC'),
      strategy_id: 'st_eth_both',
      strategy_type: 'trend',
      strategy_name: 'ETH 双向趋势',
      position_side: 'BOTH',
      trend_config: defaultTrendConfig('BOTH'),
    };
    mocks.pairsState.items = [bothPair];
    mocks.api.mockImplementation((path: string) => {
      if (path === '/api/global/config') return Promise.resolve({ version: 'global-v1', has_api_key: false, has_api_secret: false });
      if (path.startsWith('/api/exchange/symbols?')) return Promise.resolve(['ETHUSDC', 'BTCUSDC']);
      if (path.startsWith('/api/exchange/symbol-preview?')) return Promise.resolve({ symbol: 'ETHUSDC', last_price: '2500', mark_price: '2500', tick_size: '0.01', step_size: '0.001', min_qty: '0.001', min_notional: '5' });
      return Promise.resolve({});
    });

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [{ path: '/strategies/new', element: <PairConfig /> }],
    }], { initialEntries: ['/strategies/new'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    const user = userEvent.setup();
    const symbolSelect = await screen.findByLabelText('合约交易对');
    await waitFor(() => expect(symbolSelect).toBeEnabled());
    await user.click(symbolSelect);
    await user.type(symbolSelect, 'ETHUSDC');
    await user.click(await screen.findByTitle('ETHUSDC'));

    await user.click(screen.getByLabelText('交易方向'));
    const longOpts = await screen.findAllByText(/做多 · 已被「ETH 双向趋势」占用/);
    const shortOpts = await screen.findAllByText(/做空 · 已被「ETH 双向趋势」占用/);
    expect(longOpts.some(el => el.closest('.ant-select-item-option')?.classList.contains('ant-select-item-option-disabled'))).toBe(true);
    expect(shortOpts.some(el => el.closest('.ant-select-item-option')?.classList.contains('ant-select-item-option-disabled'))).toBe(true);
  }, 20000);

  it('renders PairDetail CTA Trend runtime card with indicators and post-resume guard banner', async () => {
    const trConfig = defaultTrendConfig('BOTH');
    const trPair: Types.Pair = {
      ...pair('ETHUSDC'),
      strategy_id: 'st_eth_cta',
      strategy_type: 'trend',
      strategy_name: 'ETH 双向唐奇安',
      position_side: 'BOTH',
      trend_config: trConfig,
    };
    mocks.pairsState.items = [trPair];
    mocks.snapshotState.item = {
      ...snapshot('ETHUSDC'),
      strategy_id: 'st_eth_cta',
      strategy_type: 'trend',
      strategy_name: 'ETH 双向唐奇安',
      position_side: 'BOTH',
      trend_config: trConfig,
      trend_state: {
        position_state: 'long',
        entry_price: '2500',
        entry_atr: '32',
        stop_loss_price: '2420',
        trailing_stop_price: '2540',
        trailing_extreme_price: '2580',
        stop_order_algo_id: 778899,
        last_signal: '收盘价突破唐奇安 20 周期上轨',
        cooldown_remaining: 0,
        latest_atr: '35.5',
        latest_adx: '27.4',
        latest_donchian_high: '2590',
        latest_donchian_low: '2440',
        awaiting_post_resume_bar: true,
      },
    };

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const router = createMemoryRouter([{
      element: <Shell />,
      children: [{ path: '/strategies/:id', element: <PairDetail /> }],
    }], { initialEntries: ['/strategies/st_eth_cta'] });

    render(<QueryClientProvider client={client}><RouterProvider router={router} /></QueryClientProvider>);
    expect(await screen.findByText('CTA 趋势状态 · 唐奇安突破 (1h)')).toBeInTheDocument();
    expect(screen.getByText('持有净多')).toBeInTheDocument();
    expect(screen.getByText(/防追高冷却中/)).toBeInTheDocument();
    expect(screen.getByText(/Algo #778899/)).toBeInTheDocument();
    expect(screen.getByText('35.5')).toBeInTheDocument();
    expect(screen.getByText(/27\.4/)).toBeInTheDocument();
  });
});
