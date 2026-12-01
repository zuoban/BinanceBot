import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { Form } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { BacktestCharts } from '../components/BacktestCharts';
import { BacktestResults, type ExecutedBacktestRun } from '../components/BacktestResults';
import { BatchResultDrawer, type BatchReport } from '../components/BatchResultDrawer';
import { MartingalePreview } from '../components/MartingalePreview';
import { TrendPreview } from '../components/TrendPreview';
import { defaultMartingaleConfig } from '../lib/martingalePreview';
import { defaultTrendConfig } from '../lib/trendPreview';
import type { BacktestResult, MartingaleConfig, Pair, TrendConfig } from '../lib/types';
import { pair } from './fixtures';

function MartingalePreviewHost({ config, leverage }: { config: MartingaleConfig; leverage?: number | null }) {
  const [form] = Form.useForm<Partial<MartingaleConfig>>();
  return (
    <Form form={form} initialValues={config}>
      <MartingalePreview form={form} markPrice="100" tickSize="0.01" stepSize="0.01" leverage={leverage} quote="USDC" />
    </Form>
  );
}

function TrendPreviewHost({ config, leverage }: { config: TrendConfig; leverage?: number | null }) {
  const [form] = Form.useForm<Partial<TrendConfig>>();
  return (
    <Form form={form} initialValues={config}>
      <TrendPreview form={form} markPrice="100" latestAtr="2" tickSize="0.01" stepSize="0.01" leverage={leverage} quote="USDC" />
    </Form>
  );
}

function sampleBacktestRun(id: string, overrides: Partial<BacktestResult> = {}): ExecutedBacktestRun {
  const data: BacktestResult = {
    symbol: 'SOLUSDC',
    strategy_type: 'trend',
    direction: 'BOTH',
    interval: '1h',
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
      candles: 168,
      fills: 6,
      buys: 3,
      sells: 3,
      realized_pnl: '48.0000',
      fees: '1.2000',
      funding: '0.0000',
      net_realized: '46.8000',
      unrealized_pnl: '0.0000',
      net_total: '46.8000',
      return_pct: '4.68',
      max_drawdown: '12.0000',
      max_drawdown_pct: '1.20',
      peak_position_notional: '200.00',
      avg_position_notional: '120.00',
      final_position: '0',
      final_entry_price: '0',
      final_price: '110.00',
      paused_at_ms: null,
      pause_reason: null,
      win_rate: '66.67',
      profit_factor: '2.10',
      rounds_or_trades: 3,
      stop_loss_hits: 1,
      total_maker_fees: '0.0000',
      total_taker_fees: '1.2000',
      buy_hold_return_pct: '10.00',
      buy_hold_max_drawdown_pct: '4.50',
    },
    curve: [
      { time_ms: 1_700_000_000_000, price: '100.00', net_total: '0', realized_net: '0', unrealized_pnl: '0', drawdown: '0', drawdown_pct: '0', position_notional: '0' },
      { time_ms: 1_700_030_000_000, price: '105.00', net_total: '20.0', realized_net: '10.0', unrealized_pnl: '10.0', drawdown: '5.0', drawdown_pct: '0.5', position_notional: '200' },
      { time_ms: 1_700_060_000_000, price: '110.00', net_total: '46.8', realized_net: '46.8', unrealized_pnl: '0', drawdown: '0', drawdown_pct: '0', position_notional: '0' },
    ],
    ...overrides,
  };
  return {
    id,
    ranAt: 1_700_060_000_000,
    label: `运行 ${id}`,
    data,
    minPrice: null,
    maxPrice: null,
    trendTemplate: { template: 'supertrend', atr_period: 10, multiplier: '3.0', stop_mode: 'tighter_of_both' },
  };
}

describe('Strategy previews, charts, multi-strategy drawer and backtest results', () => {
  it('renders MartingalePreview ladder with leverage initial margin estimate', () => {
    render(<MartingalePreviewHost config={defaultMartingaleConfig('LONG')} leverage={5} />);
    expect(screen.getByText(/预估起始保证金（5x）/)).toBeInTheDocument();
    expect(screen.getByRole('table', { name: '马丁加仓阶梯明细' })).toBeInTheDocument();
    expect(screen.getByText('首单')).toBeInTheDocument();
  });

  it('formats TrendPreview SHORT stop-loss distance with positive sign and displays leverage margin', () => {
    render(<TrendPreviewHost config={defaultTrendConfig('SHORT')} leverage={10} />);
    expect(screen.getByText(/空 105 \(\+5%\)/)).toBeInTheDocument();
    expect(screen.getByText(/单笔最大止损 \/ 保证金 \(10x\)/)).toBeInTheDocument();
  });

  it('renders BacktestCharts Buy & Hold benchmark legend and supports touch scrubbing', () => {
    const run = sampleBacktestRun('r1');
    render(
      <BacktestCharts
        curve={run.data.curve}
        quote="USDC"
        capital="1000"
        pausedAtMs={null}
      />,
    );
    expect(screen.getByText('同期持有')).toBeInTheDocument();
    const netSvg = screen.getByRole('img', { name: '净收益曲线图' });
    vi.spyOn(netSvg, 'getBoundingClientRect').mockReturnValue({
      left: 0, top: 0, width: 500, height: 240, right: 500, bottom: 240, x: 0, y: 0, toJSON: () => ({}),
    });
    fireEvent.touchStart(netSvg, { touches: [{ clientX: 480, clientY: 120 }] });
    expect(screen.getByText('同期持有基准')).toBeInTheDocument();
  });

  it('distinguishes multiple strategies on the same symbol inside BatchResultDrawer', () => {
    const longGrid: Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_long',
      strategy_type: 'grid',
      strategy_name: 'SOL 多头网格',
    };
    const shortMg: Pair = {
      ...pair('SOLUSDC'),
      strategy_id: 'st_sol_short_mg',
      strategy_type: 'martingale',
      strategy_name: 'SOL 空头马丁',
      martingale_config: defaultMartingaleConfig('SHORT'),
    };
    const report: BatchReport = {
      id: 1,
      action: 'pause',
      total: 2,
      outcomes: [
        { pair: longGrid, result: 'failed' },
        { pair: shortMg, result: 'not_submitted' },
      ],
    };
    render(
      <MemoryRouter>
        <BatchResultDrawer
          report={report}
          busy={new Set(['st_sol_short_mg'])}
          onClose={vi.fn()}
          onRetry={vi.fn()}
        />
      </MemoryRouter>,
    );
    expect(screen.getByText('SOL 多头网格')).toBeInTheDocument();
    expect(screen.getByText('SOL 空头马丁')).toBeInTheDocument();
    const links = screen.getAllByRole('link', { name: 'SOLUSDC' });
    expect(links[0]).toHaveAttribute('href', '/strategies/st_sol_long');
    expect(links[1]).toHaveAttribute('href', '/strategies/st_sol_short_mg');
    expect(screen.getByText('做空')).toBeInTheDocument();
  });

  it('supports BacktestResults BOTH direction badge, history switching and executed-template trend sweep apply', async () => {
    const user = userEvent.setup();
    const run1 = sampleBacktestRun('run-1', {
      trend_sweep_rows: [{
        primary_period: 12,
        secondary_param: '2.5',
        stop_atr_mult: '2.0',
        trailing_atr_mult: '3.0',
        report: sampleBacktestRun('run-1').data.report,
      }],
    });
    const run2 = sampleBacktestRun('run-2', { symbol: 'ETHUSDC' });
    const onSelectHistory = vi.fn();
    const onApplyTrendSweep = vi.fn();

    render(
      <BacktestResults
        run={run1}
        history={[run1, run2]}
        onSelectHistory={onSelectHistory}
        onClearHistory={vi.fn()}
        onApplyMartingaleSweep={vi.fn()}
        onApplyTrendSweep={onApplyTrendSweep}
      />,
    );

    expect(screen.getByLabelText('策略方向：双向')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /导出曲线 CSV/ })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /导出报告 JSON/ })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '应用参数' }));
    expect(onApplyTrendSweep).toHaveBeenCalledWith(
      expect.objectContaining({ primary_period: 12, secondary_param: '2.5' }),
      run1.trendTemplate,
    );

    await user.click(screen.getByRole('button', { name: '切换' }));
    expect(onSelectHistory).toHaveBeenCalledWith('run-2');
  });
});
