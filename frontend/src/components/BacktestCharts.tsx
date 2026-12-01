import { memo, useCallback, useId, useMemo, useRef, useState, type KeyboardEvent, type MouseEvent, type TouchEvent } from 'react';
import { Card } from 'antd';
import { buildMonotoneCurve, estimateYAxisWidth, fmtCoord, niceLinearTicks, useChartWidth, type PlotPoint } from '../lib/chartMath';
import { compactNumber, number, numeric, positivePrice, time } from '../lib/format';
import type { BacktestCurvePoint } from '../lib/types';

type ChartId = 'net' | 'drawdown' | 'price';

interface ParsedPoint {
  index: number;
  timeMs: number;
  price: number;
  netTotal: number;
  realizedNet: number;
  buyHoldNet: number | null;
  unrealizedPnl: number;
  drawdown: number;
  drawdownPct: number;
  positionNotional: number;
  raw: BacktestCurvePoint;
}

const shortTimeFormat = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

const dayOnlyFormat = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  month: '2-digit',
  day: '2-digit',
});

function formatXAxisTime(ms: number, spanMs: number): string {
  if (!Number.isFinite(ms)) return '--';
  return spanMs >= 3 * 24 * 3600_000 ? dayOnlyFormat.format(ms) : shortTimeFormat.format(ms);
}

function buildXTicks(points: readonly ParsedPoint[], plotLeft: number, plotWidth: number): { index: number; x: number; label: string }[] {
  if (!points.length) return [];
  const spanMs = points[points.length - 1].timeMs - points[0].timeMs;
  if (points.length === 1) {
    return [{ index: 0, x: plotLeft + plotWidth / 2, label: formatXAxisTime(points[0].timeMs, spanMs) }];
  }
  const desired = Math.min(points.length, Math.max(2, Math.floor(plotWidth / 96) + 1));
  const rawIndices = new Set<number>([0, points.length - 1]);
  for (let slot = 1; slot < desired - 1; slot++) {
    rawIndices.add(Math.round((slot / (desired - 1)) * (points.length - 1)));
  }
  const positioned = [...rawIndices].sort((a, b) => a - b).map(idx => ({
    index: idx,
    x: plotLeft + (idx / (points.length - 1)) * plotWidth,
    label: formatXAxisTime(points[idx].timeMs, spanMs),
  }));
  const minGap = 62;
  const kept: typeof positioned = [];
  let nextRight = Infinity;
  for (let pos = positioned.length - 1; pos >= 0; pos--) {
    const item = positioned[pos];
    if (pos === 0 || nextRight - item.x >= minGap) {
      if (pos === 0 && kept.length && kept[kept.length - 1].x - item.x < minGap && kept.length > 1) {
        kept.pop();
      }
      kept.push(item);
      nextRight = item.x;
    }
  }
  return kept.reverse();
}

function SyncedTooltip({ point, quote, width, activeX, marginTop }: {
  point: ParsedPoint;
  quote: string;
  width: number;
  activeX: number;
  marginTop: number;
}) {
  const placeLeft = activeX > width * 0.55;
  const unit = quote ? ` ${quote}` : '';
  return (
    <div
      className="chart-tooltip"
      role="status"
      aria-live="polite"
      style={placeLeft
        ? { right: Math.max(8, Math.round(width - activeX + 10)), top: marginTop }
        : { left: Math.min(Math.max(8, Math.round(activeX + 10)), Math.max(8, width - 220)), top: marginTop }}
    >
      <div className="chart-tooltip-title">{time(point.timeMs)} · 北京时间</div>
      <div className="chart-tooltip-row"><span>净收益合计</span><strong className={point.netTotal < 0 ? 'negative' : 'positive'}>{number(point.raw.net_total)}{unit}</strong></div>
      <div className="chart-tooltip-row"><span>净已实现</span><strong>{number(point.raw.realized_net)}{unit}</strong></div>
      {point.buyHoldNet !== null && (
        <div className="chart-tooltip-row"><span>同期持有基准</span><strong className={point.buyHoldNet < 0 ? 'negative' : 'positive'}>{number(point.buyHoldNet)}{unit}</strong></div>
      )}
      <div className="chart-tooltip-row"><span>未实现盈亏</span><strong>{number(point.raw.unrealized_pnl)}{unit}</strong></div>
      <div className="chart-tooltip-row"><span>当前回撤</span><strong className={point.drawdown > 0 ? 'negative' : undefined}>{number(point.raw.drawdown)}{unit} ({compactNumber(point.raw.drawdown_pct)}%)</strong></div>
      <div className="chart-tooltip-row"><span>标的价格</span><strong>{positivePrice(point.raw.price, true)}{unit}</strong></div>
      <div className="chart-tooltip-row"><span>持仓名义</span><strong>{compactNumber(point.raw.position_notional)}{unit}</strong></div>
    </div>
  );
}

interface SingleChartProps {
  chartId: ChartId;
  ariaLabel: string;
  points: readonly ParsedPoint[];
  height: number;
  activeIndex: number | null;
  activeChart: ChartId | null;
  quote: string;
  pausedAtMs: number | null;
  onHover: (chartId: ChartId, index: number | null) => void;
  onFocusIndex: (chartId: ChartId, index: number | null) => void;
  valuesForDomain: (p: ParsedPoint) => number[];
  formatYTick: (val: number) => string;
  minDomainFloor?: number;
  maxDomainCeil?: number;
  renderContent: (ctx: {
    plotLeft: number;
    plotRight: number;
    plotTop: number;
    plotBottom: number;
    plotWidth: number;
    plotHeight: number;
    yFor: (val: number) => number;
    xForIndex: (idx: number) => number;
    minVal: number;
    maxVal: number;
    gradId: string;
  }) => React.ReactNode;
}

const SingleSyncChart = memo(function SingleSyncChart({
  chartId,
  ariaLabel,
  points,
  height,
  activeIndex,
  activeChart,
  quote,
  pausedAtMs,
  onHover,
  onFocusIndex,
  valuesForDomain,
  formatYTick,
  minDomainFloor,
  maxDomainCeil,
  renderContent,
}: SingleChartProps) {
  const wrapRef = useRef<HTMLDivElement>(null);
  const rectRef = useRef<DOMRect | null>(null);
  const width = useChartWidth(wrapRef);
  const gradId = `btGrad-${chartId}-${useId().replace(/[^a-zA-Z0-9_-]/g, '')}`;
  const marginTop = 12;
  const marginBottom = 24;
  const marginLeft = 4;
  const marginRight = 12;

  const { yTicks, minVal, maxVal, yLabels, yAxisWidth } = useMemo(() => {
    let minFound = Infinity;
    let maxFound = -Infinity;
    for (const pt of points) {
      for (const val of valuesForDomain(pt)) {
        if (Number.isFinite(val)) {
          if (val < minFound) minFound = val;
          if (val > maxFound) maxFound = val;
        }
      }
    }
    if (minDomainFloor !== undefined && minFound > minDomainFloor) minFound = minDomainFloor;
    if (maxDomainCeil !== undefined && maxFound < maxDomainCeil) maxFound = maxDomainCeil;
    const domain = minFound <= maxFound ? niceLinearTicks(minFound, maxFound, 4) : { ticks: [0, 1], min: 0, max: 1 };
    const labels = domain.ticks.map(v => (Number.isFinite(v) ? formatYTick(v) : '--'));
    return {
      yTicks: domain.ticks,
      minVal: domain.min,
      maxVal: domain.max,
      yLabels: labels,
      yAxisWidth: estimateYAxisWidth(labels, 42),
    };
  }, [points, valuesForDomain, formatYTick, minDomainFloor, maxDomainCeil]);

  const plotLeft = marginLeft + yAxisWidth;
  const plotRight = Math.max(plotLeft + 40, width - marginRight);
  const plotWidth = plotRight - plotLeft;
  const plotTop = marginTop;
  const plotBottom = height - marginBottom;
  const plotHeight = Math.max(1, plotBottom - plotTop);
  const domainSpan = Math.max(1e-9, maxVal - minVal);

  const xForIndex = useCallback(
    (idx: number) => (points.length <= 1 ? plotLeft + plotWidth / 2 : plotLeft + (idx / (points.length - 1)) * plotWidth),
    [points.length, plotLeft, plotWidth],
  );
  const yFor = useCallback(
    (val: number) => plotBottom - ((val - minVal) / domainSpan) * plotHeight,
    [plotBottom, minVal, domainSpan, plotHeight],
  );

  const xTicks = useMemo(() => buildXTicks(points, plotLeft, plotWidth), [points, plotLeft, plotWidth]);

  const pauseX = useMemo(() => {
    if (pausedAtMs == null || !points.length) return null;
    const idx = points.findIndex(pt => pt.timeMs >= pausedAtMs);
    if (idx < 0) return null;
    return xForIndex(idx);
  }, [pausedAtMs, points, xForIndex]);

  const activePoint = activeIndex !== null && activeIndex >= 0 && activeIndex < points.length ? points[activeIndex] : null;
  const activeX = activePoint ? xForIndex(activePoint.index) : null;

  const updateHoverFromClientX = (clientX: number, svgEl: SVGSVGElement) => {
    if (!points.length) return;
    const rect = rectRef.current ?? (rectRef.current = svgEl.getBoundingClientRect());
    const cursorX = clientX - rect.left;
    if (cursorX < plotLeft - 8 || cursorX > plotRight + 8) {
      onHover(chartId, null);
      return;
    }
    if (points.length === 1) {
      onHover(chartId, 0);
      return;
    }
    const ratio = Math.min(1, Math.max(0, (cursorX - plotLeft) / plotWidth));
    const idx = Math.min(points.length - 1, Math.max(0, Math.round(ratio * (points.length - 1))));
    onHover(chartId, idx);
  };

  const handleMouseMove = (event: MouseEvent<SVGSVGElement>) => {
    updateHoverFromClientX(event.clientX, event.currentTarget);
  };

  const handleTouchScrub = (event: TouchEvent<SVGSVGElement>) => {
    const touch = event.touches[0];
    if (!touch) return;
    rectRef.current = null;
    updateHoverFromClientX(touch.clientX, event.currentTarget);
  };

  const handleKeyDown = (event: KeyboardEvent<SVGSVGElement>) => {
    if (!points.length) return;
    if (event.key === 'Escape') {
      onFocusIndex(chartId, null);
      return;
    }
    const cur = activeIndex ?? -1;
    let next = -1;
    if (event.key === 'ArrowRight' || event.key === 'ArrowDown') next = cur < 0 ? 0 : Math.min(points.length - 1, cur + 1);
    else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') next = cur < 0 ? points.length - 1 : Math.max(0, cur - 1);
    else if (event.key === 'Home') next = 0;
    else if (event.key === 'End') next = points.length - 1;
    if (next >= 0) {
      event.preventDefault();
      onHover(chartId, null);
      onFocusIndex(chartId, next);
    }
  };

  return (
    <div
      ref={wrapRef}
      className="chart-wrap"
      style={{ height }}
      onMouseEnter={() => { rectRef.current = null; }}
      onMouseLeave={() => { rectRef.current = null; onHover(chartId, null); }}
    >
      <svg
        className="chart-surface"
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        tabIndex={0}
        role="img"
        aria-label={ariaLabel}
        onMouseMove={handleMouseMove}
        onTouchStart={handleTouchScrub}
        onTouchMove={handleTouchScrub}
        onTouchEnd={() => { rectRef.current = null; onHover(chartId, null); }}
        onKeyDown={handleKeyDown}
        onBlur={() => onFocusIndex(chartId, null)}
      >
        <g className="chart-grid" aria-hidden="true">
          {yTicks.map(tick => {
            const tickY = yFor(tick);
            return <line key={tick} x1={plotLeft} x2={plotRight} y1={tickY} y2={tickY} stroke="var(--border-hairline)" />;
          })}
        </g>
        <g className="chart-axis chart-axis-y" aria-hidden="true">
          {yTicks.map((tick, idx) => (
            <text key={tick} x={plotLeft - 6} y={yFor(tick) + 4} textAnchor="end" className="chart-tick">{yLabels[idx]}</text>
          ))}
        </g>
        <g className="chart-axis chart-axis-x" aria-hidden="true">
          {xTicks.map((tick, idx) => {
            const anchor = xTicks.length === 1 ? 'middle' : idx === 0 ? 'start' : idx === xTicks.length - 1 ? 'end' : 'middle';
            return <text key={tick.index} x={tick.x} y={height - 6} textAnchor={anchor} className="chart-tick">{tick.label}</text>;
          })}
        </g>
        <g className="chart-plot-layer">
          {pauseX !== null && (
            <line
              x1={pauseX}
              x2={pauseX}
              y1={plotTop}
              y2={plotBottom}
              stroke="var(--sig-yellow)"
              strokeDasharray="4 3"
              strokeWidth={1.5}
            />
          )}
          {renderContent({ plotLeft, plotRight, plotTop, plotBottom, plotWidth, plotHeight, yFor, xForIndex, minVal, maxVal, gradId })}
          {activeX !== null && (
            <line
              x1={activeX}
              x2={activeX}
              y1={plotTop}
              y2={plotBottom}
              stroke="var(--border-strong)"
              strokeDasharray="3 4"
            />
          )}
        </g>
      </svg>
      {activePoint && activeX !== null && activeChart === chartId && (
        <SyncedTooltip point={activePoint} quote={quote} width={width} activeX={activeX} marginTop={marginTop} />
      )}
    </div>
  );
});

export const BacktestCharts = memo(function BacktestCharts({
  curve,
  quote,
  capital,
  minPrice,
  maxPrice,
  pausedAtMs,
}: {
  curve: readonly BacktestCurvePoint[];
  quote: string;
  capital?: string | null;
  minPrice?: string | null;
  maxPrice?: string | null;
  pausedAtMs: number | null;
}) {
  const [hoverState, setHoverState] = useState<{ chart: ChartId; index: number } | null>(null);
  const [focusState, setFocusState] = useState<{ chart: ChartId; index: number } | null>(null);

  const handleHover = useCallback((chart: ChartId, index: number | null) => {
    setHoverState(index === null ? null : { chart, index });
  }, []);

  const handleFocus = useCallback((chart: ChartId, index: number | null) => {
    setFocusState(index === null ? null : { chart, index });
  }, []);

  const activeIndex = hoverState?.index ?? focusState?.index ?? null;
  const activeChart = hoverState?.chart ?? focusState?.chart ?? null;

  const capitalNum = numeric(capital);
  const points = useMemo<ParsedPoint[]>(() => {
    let firstPrice: number | null = null;
    const parsed: ParsedPoint[] = [];
    for (const raw of curve) {
      const price = numeric(raw.price);
      const netTotal = numeric(raw.net_total);
      const realizedNet = numeric(raw.realized_net);
      const unrealizedPnl = numeric(raw.unrealized_pnl);
      const drawdown = numeric(raw.drawdown);
      const drawdownPct = numeric(raw.drawdown_pct);
      const positionNotional = numeric(raw.position_notional);
      if (price === null || netTotal === null || realizedNet === null || drawdown === null) continue;
      if (firstPrice === null && price > 0) firstPrice = price;
      const buyHoldNet = capitalNum !== null && capitalNum > 0 && firstPrice !== null && firstPrice > 0
        ? capitalNum * ((price - firstPrice) / firstPrice)
        : null;
      parsed.push({
        index: parsed.length,
        timeMs: raw.time_ms,
        price,
        netTotal,
        realizedNet,
        buyHoldNet,
        unrealizedPnl: unrealizedPnl ?? 0,
        drawdown,
        drawdownPct: drawdownPct ?? 0,
        positionNotional: positionNotional ?? 0,
        raw,
      });
    }
    return parsed;
  }, [curve, capitalNum]);

  const hasBuyHold = points.some(p => p.buyHoldNet !== null);
  const parsedMinBound = numeric(minPrice);
  const parsedMaxBound = numeric(maxPrice);

  const netDomain = useCallback((p: ParsedPoint) => (
    p.buyHoldNet !== null ? [p.netTotal, p.realizedNet, p.buyHoldNet] : [p.netTotal, p.realizedNet]
  ), []);
  const ddDomain = useCallback((p: ParsedPoint) => [-Math.max(0, p.drawdown)], []);
  const priceDomain = useCallback((p: ParsedPoint) => [p.price], []);

  const formatMoneyTick = useCallback((val: number) => compactNumber(val, 2), []);
  const formatPriceTick = useCallback((val: number) => {
    if (val <= 0) return '0';
    return compactNumber(val, val < 1 ? 4 : 2);
  }, []);

  if (!points.length) {
    return (
      <Card title="回测曲线">
        <div className="history-empty">暂无可绘制的曲线数据</div>
      </Card>
    );
  }

  return (
    <div className="backtest-charts-stack">
      <Card
        title="净收益曲线"
        extra={
          <div className="chart-legend" aria-label="净收益图例">
            <span className="chart-legend-item"><span className="backtest-legend-line backtest-legend-equity" aria-hidden="true" />净收益合计</span>
            <span className="chart-legend-item"><span className="backtest-legend-line backtest-legend-realized" aria-hidden="true" />净已实现</span>
            {hasBuyHold && <span className="chart-legend-item"><span className="backtest-legend-line backtest-legend-benchmark" aria-hidden="true" />同期持有</span>}
            {pausedAtMs !== null && <span className="chart-legend-item"><span className="backtest-legend-line backtest-legend-pause" aria-hidden="true" />触发暂停</span>}
          </div>
        }
      >
        <div className="chart">
          <SingleSyncChart
            chartId="net"
            ariaLabel="净收益曲线图"
            points={points}
            height={240}
            activeIndex={activeIndex}
            activeChart={activeChart}
            quote={quote}
            pausedAtMs={pausedAtMs}
            onHover={handleHover}
            onFocusIndex={handleFocus}
            valuesForDomain={netDomain}
            formatYTick={formatMoneyTick}
            renderContent={({ plotLeft, plotRight, plotBottom, yFor, xForIndex, minVal, maxVal, gradId }) => {
              const netPts: PlotPoint[] = points.map(p => ({ x: xForIndex(p.index), y: yFor(p.netTotal) }));
              const realizedPts: PlotPoint[] = points.map(p => ({ x: xForIndex(p.index), y: yFor(p.realizedNet) }));
              const buyHoldPts: PlotPoint[] = hasBuyHold
                ? points.flatMap(p => (p.buyHoldNet !== null ? [{ x: xForIndex(p.index), y: yFor(p.buyHoldNet) }] : []))
                : [];
              const zeroY = minVal <= 0 && maxVal >= 0 ? yFor(0) : plotBottom;
              const netCurve = buildMonotoneCurve(netPts, Math.min(plotBottom, zeroY));
              const realizedCurve = buildMonotoneCurve(realizedPts);
              const buyHoldCurve = buyHoldPts.length >= 2 ? buildMonotoneCurve(buyHoldPts) : null;
              const activePt = activeIndex !== null ? points[activeIndex] : null;
              return (
                <>
                  <defs>
                    <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
                      <stop offset="0%" stopColor="var(--history-equity)" stopOpacity={0.2} />
                      <stop offset="100%" stopColor="var(--history-equity)" stopOpacity={0} />
                    </linearGradient>
                  </defs>
                  {minVal < 0 && maxVal > 0 && (
                    <line x1={plotLeft} x2={plotRight} y1={zeroY} y2={zeroY} stroke="var(--border-strong)" strokeDasharray="2 3" />
                  )}
                  {netCurve.areaPath && <path d={netCurve.areaPath} fill={`url(#${gradId})`} />}
                  {buyHoldCurve?.linePath && (
                    <path d={buyHoldCurve.linePath} fill="none" stroke="var(--text-muted)" strokeWidth={1.35} strokeDasharray="2 3" opacity={0.8} />
                  )}
                  {realizedCurve.linePath && (
                    <path d={realizedCurve.linePath} fill="none" stroke="var(--text-secondary)" strokeWidth={1.5} strokeDasharray="4 3" />
                  )}
                  {netCurve.linePath && (
                    <path d={netCurve.linePath} fill="none" stroke="var(--history-equity)" strokeWidth={2} />
                  )}
                  {points.length === 1 && (
                    <circle cx={netPts[0].x} cy={netPts[0].y} r={3.5} fill="var(--history-equity)" />
                  )}
                  {activePt && (
                    <>
                      {activePt.buyHoldNet !== null && (
                        <circle cx={xForIndex(activePt.index)} cy={yFor(activePt.buyHoldNet)} r={2.8} fill="var(--text-muted)" />
                      )}
                      <circle cx={xForIndex(activePt.index)} cy={yFor(activePt.realizedNet)} r={3} fill="var(--text-secondary)" />
                      <circle cx={xForIndex(activePt.index)} cy={yFor(activePt.netTotal)} r={4} fill="var(--history-equity)" />
                    </>
                  )}
                </>
              );
            }}
          />
        </div>
      </Card>

      <div className="backtest-secondary-charts">
        <Card title="回撤曲线">
          <div className="chart">
            <SingleSyncChart
              chartId="drawdown"
              ariaLabel="回撤曲线图"
              points={points}
              height={188}
              activeIndex={activeIndex}
              activeChart={activeChart}
              quote={quote}
              pausedAtMs={pausedAtMs}
              onHover={handleHover}
              onFocusIndex={handleFocus}
              valuesForDomain={ddDomain}
              formatYTick={formatMoneyTick}
              maxDomainCeil={0}
              renderContent={({ plotLeft, plotRight, yFor, xForIndex, gradId }) => {
                const ddPts: PlotPoint[] = points.map(p => ({ x: xForIndex(p.index), y: yFor(-Math.max(0, p.drawdown)) }));
                const zeroY = yFor(0);
                const ddCurve = buildMonotoneCurve(ddPts);
                const areaPath = ddPts.length >= 2 && ddCurve.linePath
                  ? `${ddCurve.linePath}L${fmtCoord(ddPts[ddPts.length - 1].x)},${fmtCoord(zeroY)}L${fmtCoord(ddPts[0].x)},${fmtCoord(zeroY)}Z`
                  : null;
                const activePt = activeIndex !== null ? points[activeIndex] : null;
                return (
                  <>
                    <defs>
                      <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
                        <stop offset="0%" stopColor="var(--negative)" stopOpacity={0.04} />
                        <stop offset="100%" stopColor="var(--negative)" stopOpacity={0.22} />
                      </linearGradient>
                    </defs>
                    <line x1={plotLeft} x2={plotRight} y1={zeroY} y2={zeroY} stroke="var(--border-strong)" />
                    {areaPath && <path d={areaPath} fill={`url(#${gradId})`} />}
                    {ddCurve.linePath && <path d={ddCurve.linePath} fill="none" stroke="var(--negative)" strokeWidth={1.75} />}
                    {points.length === 1 && <circle cx={ddPts[0].x} cy={ddPts[0].y} r={3.5} fill="var(--negative)" />}
                    {activePt && <circle cx={xForIndex(activePt.index)} cy={yFor(-Math.max(0, activePt.drawdown))} r={4} fill="var(--negative)" />}
                  </>
                );
              }}
            />
          </div>
        </Card>

        <Card title="标的走势">
          <div className="chart">
            <SingleSyncChart
              chartId="price"
              ariaLabel="标的价格走势图"
              points={points}
              height={188}
              activeIndex={activeIndex}
              activeChart={activeChart}
              quote={quote}
              pausedAtMs={pausedAtMs}
              onHover={handleHover}
              onFocusIndex={handleFocus}
              valuesForDomain={priceDomain}
              formatYTick={formatPriceTick}
              renderContent={({ plotLeft, plotRight, yFor, xForIndex, minVal, maxVal }) => {
                const pricePts: PlotPoint[] = points.map(p => ({ x: xForIndex(p.index), y: yFor(p.price) }));
                const priceCurve = buildMonotoneCurve(pricePts);
                const activePt = activeIndex !== null ? points[activeIndex] : null;
                const showMin = parsedMinBound !== null && parsedMinBound >= minVal && parsedMinBound <= maxVal;
                const showMax = parsedMaxBound !== null && parsedMaxBound >= minVal && parsedMaxBound <= maxVal;
                return (
                  <>
                    {showMin && (
                      <line x1={plotLeft} x2={plotRight} y1={yFor(parsedMinBound)} y2={yFor(parsedMinBound)} stroke="var(--positive)" strokeDasharray="3 3" opacity={0.75} />
                    )}
                    {showMax && (
                      <line x1={plotLeft} x2={plotRight} y1={yFor(parsedMaxBound)} y2={yFor(parsedMaxBound)} stroke="var(--negative)" strokeDasharray="3 3" opacity={0.75} />
                    )}
                    {priceCurve.linePath && <path d={priceCurve.linePath} fill="none" stroke="var(--text-primary)" strokeWidth={1.75} />}
                    {points.length === 1 && <circle cx={pricePts[0].x} cy={pricePts[0].y} r={3.5} fill="var(--text-primary)" />}
                    {activePt && <circle cx={xForIndex(activePt.index)} cy={yFor(activePt.price)} r={4} fill="var(--accent)" />}
                  </>
                );
              }}
            />
          </div>
        </Card>
      </div>
    </div>
  );
});
