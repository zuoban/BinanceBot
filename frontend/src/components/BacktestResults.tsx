import { memo } from 'react';
import { Alert, Button, Card, Descriptions, Space, Table } from 'antd';
import { DeleteOutlined, DownloadOutlined, PauseCircleOutlined } from '@ant-design/icons';
import { formatFundingImpact } from '../lib/backtest';
import { formatDecimal, parseSignedDecimal } from '../lib/decimal';
import { downloadBlob, downloadCsv, toCsv } from '../lib/exportCsv';
import { compactNumber, directionLabel, number, positivePrice, quantity, time } from '../lib/format';
import { quoteAsset } from '../lib/portfolio';
import type {
  BacktestResult,
  MartingaleSweepRow,
  TrendSweepRow,
  TrendTemplateConfig,
} from '../lib/types';
import { BacktestCharts } from './BacktestCharts';
import { DirectionTag, Pnl, SignalChip, StrategyTypeTag } from './Common';

export interface ExecutedBacktestRun {
  id: string;
  ranAt: number;
  label: string;
  data: BacktestResult;
  minPrice: string | null;
  maxPrice: string | null;
  trendTemplate: TrendTemplateConfig | null;
}

function buildCurveCsv(result: BacktestResult): string {
  return toCsv(
    ['时间（北京）', '标的价格', '净收益合计', '净已实现', '未实现盈亏', '当前回撤', '回撤率(%)', '持仓名义价值'],
    result.curve.map(pt => [
      time(pt.time_ms),
      pt.price,
      pt.net_total,
      pt.realized_net,
      pt.unrealized_pnl,
      pt.drawdown,
      pt.drawdown_pct,
      pt.position_notional,
    ]),
  );
}

function feePercent(rate: string) {
  const parsed = parseSignedDecimal(rate);
  return parsed ? `${formatDecimal(parsed.n * 100n, parsed.s)}%` : '—';
}

export const BacktestResults = memo(function BacktestResults({
  run,
  history,
  onSelectHistory,
  onClearHistory,
  onApplyMartingaleSweep,
  onApplyTrendSweep,
}: {
  run: ExecutedBacktestRun;
  history: readonly ExecutedBacktestRun[];
  onSelectHistory: (id: string) => void;
  onClearHistory: () => void;
  onApplyMartingaleSweep: (row: MartingaleSweepRow) => void;
  onApplyTrendSweep: (row: TrendSweepRow, executedTemplate: TrendTemplateConfig | null) => void;
}) {
  const result = run.data;
  const resultQuote = quoteAsset(result.symbol);
  const fundingImpact = formatFundingImpact(result.report.funding);
  const finalPositionParsed = parseSignedDecimal(result.report.final_position);
  const hasFinalPosition = Boolean(finalPositionParsed && finalPositionParsed.n !== 0n);

  const exportReportJson = () => {
    const payload = JSON.stringify(result, null, 2);
    const stamp = new Date(run.ranAt).toISOString().replace(/[:.]/g, '-').slice(0, 19);
    downloadBlob(
      new Blob([payload], { type: 'application/json;charset=utf-8' }),
      `backtest-report-${result.symbol}-${result.strategy_type}-${stamp}.json`,
    );
  };

  const exportCurveCsv = () => {
    const stamp = new Date(run.ranAt).toISOString().replace(/[:.]/g, '-').slice(0, 19);
    downloadCsv(
      `backtest-curve-${result.symbol}-${result.strategy_type}-${stamp}.csv`,
      buildCurveCsv(result),
    );
  };

  return (
    <div className="backtest-results">
      <div className="backtest-result-meta">
        <strong className="numeric">{result.symbol}</strong>
        <StrategyTypeTag type={result.strategy_type} />
        <DirectionTag direction={result.direction} />
        <span className="muted numeric">
          {time(result.start_ms)} 至 {time(result.last_close_ms ?? result.end_ms)} · {result.report.candles.toLocaleString('en-US')} 根 {result.interval} K 线{result.last_close_ms != null && '（截至最后收盘）'}
        </span>
        {result.cached_klines && <SignalChip tier="blue" compact>命中行情缓存</SignalChip>}
        {result.report.paused_at_ms !== null && (
          <SignalChip tier="yellow" icon={<PauseCircleOutlined />}>
            于 {time(result.report.paused_at_ms)} 暂停{result.report.pause_reason ? `：${result.report.pause_reason}` : ''}
          </SignalChip>
        )}
        <div className="backtest-result-actions">
          <Button size="small" icon={<DownloadOutlined />} onClick={exportCurveCsv} disabled={!result.curve.length}>
            导出曲线 CSV
          </Button>
          <Button size="small" icon={<DownloadOutlined />} onClick={exportReportJson}>
            导出报告 JSON
          </Button>
        </div>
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
          <Descriptions.Item label="回放成本参数">
            {[
              result.strategy_type !== 'trend' && `Maker ${feePercent(result.maker_fee_rate)}`,
              result.strategy_type !== 'grid' && `Taker ${feePercent(result.taker_fee_rate)}`,
              result.strategy_type !== 'grid' && `滑点 ${result.slippage_bps} bps`,
              `8h 资金费率 ${feePercent(result.funding_rate_8h)}`,
            ].filter(Boolean).join(' · ')}
          </Descriptions.Item>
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
            <span className={fundingImpact.tone === 'negative' ? 'negative numeric' : fundingImpact.tone === 'positive' ? 'positive numeric' : 'numeric'}>
              {fundingImpact.text} {resultQuote}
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
                  <Button type="link" size="small" onClick={() => onApplyMartingaleSweep(row)}>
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
                  <Button type="link" size="small" onClick={() => onApplyTrendSweep(row, run.trendTemplate)}>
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
        capital={result.capital}
        minPrice={run.minPrice}
        maxPrice={run.maxPrice}
        pausedAtMs={result.report.paused_at_ms}
      />

      {history.length > 1 && (
        <Card
          title={`最近回测对比（${history.length} 次）`}
          className="backtest-breakdown-card"
          extra={
            <Button size="small" type="text" icon={<DeleteOutlined />} onClick={onClearHistory}>
              清空记录
            </Button>
          }
        >
          <Table<ExecutedBacktestRun>
            size="small"
            pagination={false}
            rowKey="id"
            rowClassName={(item) => (item.id === run.id ? 'backtest-history-active' : '')}
            dataSource={[...history]}
            scroll={{ x: true }}
            columns={[
              {
                title: '标的 / 策略',
                key: 'ident',
                render: (_, item) => (
                  <Space size={6} wrap>
                    <strong className="numeric">{item.data.symbol}</strong>
                    <StrategyTypeTag type={item.data.strategy_type} />
                    <span className="muted">{directionLabel(item.data.direction)} · {item.data.interval}/{item.data.days}天</span>
                  </Space>
                ),
              },
              { title: '参数摘要', dataIndex: 'label', key: 'label', ellipsis: true },
              {
                title: '净收益',
                key: 'net_total',
                render: (_, item) => <Pnl value={item.data.report.net_total} compact />,
              },
              {
                title: '收益率%',
                key: 'return_pct',
                render: (_, item) => `${compactNumber(item.data.report.return_pct)}%`,
              },
              {
                title: '最大回撤%',
                key: 'max_dd',
                render: (_, item) => `${compactNumber(item.data.report.max_drawdown_pct)}%`,
              },
              {
                title: '胜率%',
                key: 'win_rate',
                render: (_, item) => `${compactNumber(item.data.report.win_rate)}%`,
              },
              {
                title: '查看',
                key: 'select',
                render: (_, item) => (
                  <Button
                    type="link"
                    size="small"
                    disabled={item.id === run.id}
                    onClick={() => onSelectHistory(item.id)}
                  >
                    {item.id === run.id ? '当前' : '切换'}
                  </Button>
                ),
              },
            ]}
          />
        </Card>
      )}
    </div>
  );
});
