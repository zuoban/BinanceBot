import { useMemo, useState } from 'react';
import { Form, Input } from 'antd';
import type { FormInstance } from 'antd';
import { CloseCircleOutlined, WarningOutlined } from '@ant-design/icons';
import { buildMartingalePreview, defaultMartingaleConfig } from '../lib/martingalePreview';
import { positiveDecimalText } from '../lib/format';
import type { MartingaleConfig } from '../lib/types';

const DEFAULT_MARTINGALE = defaultMartingaleConfig();

export function MartingalePreview<Values extends Partial<MartingaleConfig>>({
  form,
  markPrice,
  tickSize,
  stepSize,
  leverage,
  quote,
}: {
  form: FormInstance<Values>;
  markPrice?: string | null;
  tickSize?: string | null;
  stepSize?: string | null;
  leverage?: number | null;
  quote: string;
}) {
  const [typed, setTyped] = useState('');

  const direction = (Form.useWatch('direction', form) as MartingaleConfig['direction'] | undefined) ?? DEFAULT_MARTINGALE.direction;
  const baseOrderUsdc = (Form.useWatch('base_order_usdc', form) as string | undefined) ?? DEFAULT_MARTINGALE.base_order_usdc;
  const safetyOrderUsdc = (Form.useWatch('safety_order_usdc', form) as string | undefined) ?? DEFAULT_MARTINGALE.safety_order_usdc;
  const maxSafetyOrders = Number(Form.useWatch('max_safety_orders', form) ?? DEFAULT_MARTINGALE.max_safety_orders);
  const priceDeviationPct = (Form.useWatch('price_deviation_pct', form) as string | undefined) ?? DEFAULT_MARTINGALE.price_deviation_pct;
  const stepScale = (Form.useWatch('step_scale', form) as string | undefined) ?? DEFAULT_MARTINGALE.step_scale;
  const volumeScale = (Form.useWatch('volume_scale', form) as string | undefined) ?? DEFAULT_MARTINGALE.volume_scale;
  const activeSafetyWindow = Number(Form.useWatch('active_safety_window', form) ?? DEFAULT_MARTINGALE.active_safety_window);
  const takeProfitPct = (Form.useWatch('take_profit_pct', form) as string | undefined) ?? DEFAULT_MARTINGALE.take_profit_pct;
  const trailingTpCallbackPct = (Form.useWatch('trailing_tp_callback_pct', form) as string | null | undefined) ?? null;
  const stopLossPct = (Form.useWatch('stop_loss_pct', form) as string | null | undefined) ?? null;
  const maxPositionUsdc = (Form.useWatch('max_position_usdc', form) as string | null | undefined) ?? null;
  const trendEmaEnabled = Form.useWatch('trend_ema_enabled' as keyof Values, form) as boolean | undefined;
  const trendEmaInterval = Form.useWatch('trend_ema_interval' as keyof Values, form) as string | undefined;
  const trendEmaPeriod = Form.useWatch('trend_ema_period' as keyof Values, form) as number | undefined;
  const stopLossCooldownBars = Form.useWatch('stop_loss_cooldown_bars', form) as number | undefined;

  const cleanMark = positiveDecimalText(markPrice);
  const hasMark = cleanMark !== null;
  const reference = cleanMark ?? typed;

  const configSnapshot: MartingaleConfig = useMemo(() => ({
    ...DEFAULT_MARTINGALE,
    direction,
    base_order_usdc: String(baseOrderUsdc ?? ''),
    safety_order_usdc: String(safetyOrderUsdc ?? ''),
    max_safety_orders: maxSafetyOrders,
    price_deviation_pct: String(priceDeviationPct ?? ''),
    step_scale: String(stepScale ?? ''),
    volume_scale: String(volumeScale ?? ''),
    active_safety_window: activeSafetyWindow,
    take_profit_pct: String(takeProfitPct ?? ''),
    trailing_tp_callback_pct: trailingTpCallbackPct != null && String(trailingTpCallbackPct).trim() !== '' ? String(trailingTpCallbackPct) : null,
    stop_loss_pct: stopLossPct != null && String(stopLossPct).trim() !== '' ? String(stopLossPct) : null,
    trend_ema_filter: trendEmaEnabled === false ? null : (trendEmaEnabled ? { interval: String(trendEmaInterval ?? '1h'), period: Number(trendEmaPeriod ?? 50) } : DEFAULT_MARTINGALE.trend_ema_filter),
    stop_loss_cooldown_bars: stopLossCooldownBars != null ? Number(stopLossCooldownBars) : DEFAULT_MARTINGALE.stop_loss_cooldown_bars,
    max_position_usdc: maxPositionUsdc != null && String(maxPositionUsdc).trim() !== '' ? String(maxPositionUsdc) : null,
  }), [
    direction,
    baseOrderUsdc,
    safetyOrderUsdc,
    maxSafetyOrders,
    priceDeviationPct,
    stepScale,
    volumeScale,
    activeSafetyWindow,
    takeProfitPct,
    trailingTpCallbackPct,
    stopLossPct,
    trendEmaEnabled,
    trendEmaInterval,
    trendEmaPeriod,
    stopLossCooldownBars,
    maxPositionUsdc,
  ]);

  const preview = useMemo(() => buildMartingalePreview({
    referencePrice: reference,
    config: configSnapshot,
    leverage,
    tickSize: positiveDecimalText(tickSize),
    stepSize: positiveDecimalText(stepSize),
  }), [reference, configSnapshot, leverage, tickSize, stepSize]);

  return (
    <section className="grid-preview" aria-label="马丁阶梯预览">
      <div className="grid-preview-head">
        <h3>马丁阶梯预演</h3>
        <div className="grid-preview-meta">
          {hasMark ? (
            <span className="muted">以当前标记价 {reference} 为首单基准价</span>
          ) : (
            <Input
              size="small"
              className="grid-preview-reference"
              aria-label="预览参考价格"
              placeholder="输入参考价格"
              inputMode="decimal"
              value={typed}
              onChange={(event) => setTyped(event.target.value.trim())}
            />
          )}
        </div>
      </div>

      {preview && preview.errors.length > 0 ? (
        <div className="grid-preview-notice grid-preview-error" role="alert">
          <CloseCircleOutlined aria-hidden="true" />
          <span><strong>参数校验未通过：</strong>{preview.errors.join('；')}</span>
        </div>
      ) : !preview ? (
        <p className="muted grid-preview-empty">填写首单、安全单及参考价格后实时推演 0–N 档摊薄均价与止盈止损线。</p>
      ) : (
        <>
          <div className="martingale-preview-summary">
            <span>满仓总投入：<strong>{preview.totalMaxUsdc} {quote}</strong></span>
            <span>最大安全单累计偏离：<strong>{direction === 'LONG' ? '-' : '+'}{preview.maxCumulativeDeviationPct}%</strong></span>
            {preview.estimatedInitialMargin && (
              <span>预估起始保证金（{leverage}x）：<strong>{preview.estimatedInitialMargin} {quote}</strong></span>
            )}
            {preview.stopLossPrice && (
              <span>硬止损线（{direction === 'LONG' ? '-' : '+'}{preview.stopLossDeviationPct}%）：<strong>{preview.stopLossPrice}</strong></span>
            )}
          </div>
          <div className="table-wrap">
            <table className="martingale-ladder-table" aria-label="马丁加仓阶梯明细">
              <thead>
                <tr>
                  <th>档位</th>
                  <th>偏离</th>
                  <th>触发价</th>
                  <th>本档金额 ({quote})</th>
                  <th>累计投入</th>
                  <th>持仓均价</th>
                  <th>止盈价</th>
                  <th>回本反弹</th>
                </tr>
              </thead>
              <tbody>
                {preview.levels.map((level) => (
                  <tr key={level.index}>
                    <td>{level.label}</td>
                    <td className="num">{level.index === 0 ? '0%' : `${direction === 'LONG' ? '-' : '+'}${level.deviationPct}%`}</td>
                    <td className="num">{level.triggerPrice}</td>
                    <td className="num">{level.orderUsdc}</td>
                    <td className="num">{level.cumulativeUsdc}</td>
                    <td className="num">{level.avgPrice}</td>
                    <td className="num">{level.takeProfitPrice}</td>
                    <td className="num">{level.requiredRecoveryPct}%</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {preview.exceedsMaxPosition && (
            <p className="grid-preview-notice grid-preview-warning" role="alert">
              <WarningOutlined aria-hidden="true" />
              <span><strong>最大持仓限制提醒：</strong>满仓累计投入 ({preview.totalMaxUsdc} {quote}) 超过最大持仓名义价值 ({String(maxPositionUsdc)} {quote})，触及上限后的剩余安全单将被跳过或暂停。</span>
            </p>
          )}
          {preview.feeWarning && (
            <p className="grid-preview-notice grid-preview-warning" role="alert">
              <WarningOutlined aria-hidden="true" />
              <span><strong>手续费提示：</strong>{preview.feeWarning}</span>
            </p>
          )}
        </>
      )}
    </section>
  );
}
