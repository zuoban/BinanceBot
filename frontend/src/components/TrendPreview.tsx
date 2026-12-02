import { useMemo, useState } from 'react';
import { Form, Input } from 'antd';
import type { FormInstance } from 'antd';
import { CloseCircleOutlined } from '@ant-design/icons';
import { positiveDecimalText } from '../lib/format';
import { buildTrendPreview, defaultTrendConfig, hasDynamicStopUpdates } from '../lib/trendPreview';
import type { TrendConfig } from '../lib/types';

const DEFAULT_TREND = defaultTrendConfig();

export function TrendPreview<Values extends Partial<TrendConfig>>({
  form,
  markPrice,
  latestAtr,
  tickSize,
  stepSize,
  leverage,
  quote,
}: {
  form: FormInstance<Values>;
  markPrice?: string | null;
  latestAtr?: string | null;
  tickSize?: string | null;
  stepSize?: string | null;
  leverage?: number | null;
  quote: string;
}) {
  const [typedPrice, setTypedPrice] = useState('');
  const [typedAtr, setTypedAtr] = useState('');

  const direction = (Form.useWatch('direction', { form, preserve: true }) as TrendConfig['direction'] | undefined) ?? DEFAULT_TREND.direction;
  const klineInterval = (Form.useWatch('kline_interval', { form, preserve: true }) as string | undefined) ?? DEFAULT_TREND.kline_interval;
  const template = (Form.useWatch('template', { form, preserve: true }) as TrendConfig['template'] | undefined) ?? DEFAULT_TREND.template;
  const sizing = (Form.useWatch('sizing', { form, preserve: true }) as TrendConfig['sizing'] | undefined) ?? DEFAULT_TREND.sizing;
  const atrPeriod = Number(Form.useWatch('atr_period', { form, preserve: true }) ?? DEFAULT_TREND.atr_period);
  const stopAtrMult = (Form.useWatch('stop_atr_mult', { form, preserve: true }) as string | null | undefined) ?? null;
  const trailingActivationPct = (Form.useWatch('trailing_activation_pct', { form, preserve: true }) as string | null | undefined) ?? null;
  const trailingCallbackPct = (Form.useWatch('trailing_callback_pct', { form, preserve: true }) as string | null | undefined) ?? null;
  const trailingAtrMult = (Form.useWatch('trailing_atr_mult', { form, preserve: true }) as string | null | undefined) ?? null;
  const slUpdateDebouncePct = (Form.useWatch('sl_update_debounce_pct', { form, preserve: true }) as string | undefined) ?? DEFAULT_TREND.sl_update_debounce_pct;
  const maxPositionUsdc = (Form.useWatch('max_position_usdc', { form, preserve: true }) as string | null | undefined) ?? null;
  const adxEnabled = Form.useWatch('adx_filter_enabled' as keyof Values, { form, preserve: true }) as boolean | undefined;
  const adxPeriod = Form.useWatch('adx_period' as keyof Values, { form, preserve: true }) as number | undefined;
  const adxMinAdx = Form.useWatch('adx_min_adx' as keyof Values, { form, preserve: true }) as string | undefined;

  const cleanMark = positiveDecimalText(markPrice);
  const hasMark = cleanMark !== null;
  const referencePrice = cleanMark ?? typedPrice;
  const cleanAtr = positiveDecimalText(latestAtr);
  const sampleAtr = cleanAtr ?? typedAtr;

  const configSnapshot: TrendConfig = useMemo(() => ({
    direction,
    kline_interval: klineInterval,
    template,
    sizing,
    atr_period: atrPeriod,
    stop_atr_mult: stopAtrMult != null && String(stopAtrMult).trim() !== '' ? String(stopAtrMult) : null,
    trailing_activation_pct: trailingActivationPct != null && String(trailingActivationPct).trim() !== '' ? String(trailingActivationPct) : null,
    trailing_callback_pct: trailingCallbackPct != null && String(trailingCallbackPct).trim() !== '' ? String(trailingCallbackPct) : null,
    trailing_atr_mult: trailingAtrMult != null && String(trailingAtrMult).trim() !== '' ? String(trailingAtrMult) : null,
    sl_update_debounce_pct: String(slUpdateDebouncePct ?? ''),
    max_position_usdc: maxPositionUsdc != null && String(maxPositionUsdc).trim() !== '' ? String(maxPositionUsdc) : null,
    min_liquidation_distance_pct: null,
    adx_filter: adxEnabled === false ? null : (adxEnabled ? { period: Number(adxPeriod ?? 14), min_adx: String(adxMinAdx ?? '20') } : DEFAULT_TREND.adx_filter),
  }), [
    direction,
    klineInterval,
    template,
    sizing,
    atrPeriod,
    stopAtrMult,
    trailingActivationPct,
    trailingCallbackPct,
    trailingAtrMult,
    slUpdateDebouncePct,
    maxPositionUsdc,
    adxEnabled,
    adxPeriod,
    adxMinAdx,
  ]);

  const preview = useMemo(() => buildTrendPreview({
    referencePrice,
    sampleAtr,
    config: configSnapshot,
    leverage,
    tickSize: positiveDecimalText(tickSize),
    stepSize: positiveDecimalText(stepSize),
  }), [referencePrice, sampleAtr, configSnapshot, leverage, tickSize, stepSize]);

  return (
    <section className="grid-preview" aria-label="CTA 趋势风控预演">
      <div className="grid-preview-head">
        <h3>CTA 趋势仓位与止损预演</h3>
        <div className="grid-preview-meta">
          {hasMark ? (
            <span className="muted">基准价 {referencePrice}</span>
          ) : (
            <Input
              size="small"
              className="grid-preview-reference"
              aria-label="预览参考价格"
              placeholder="输入参考价格"
              inputMode="decimal"
              value={typedPrice}
              onChange={(event) => setTypedPrice(event.target.value.trim())}
            />
          )}
          {!cleanAtr && (
            <Input
              size="small"
              className="grid-preview-reference"
              aria-label="预览参考 ATR"
              placeholder="参考 ATR (默认 1.5%)"
              inputMode="decimal"
              value={typedAtr}
              onChange={(event) => setTypedAtr(event.target.value.trim())}
            />
          )}
        </div>
      </div>

      {preview.errors.length > 0 && (
        <div className="grid-preview-errors" role="alert">
          {preview.errors.map(err => (
            <div key={err}>
              <CloseCircleOutlined />
              <span>{err}</span>
            </div>
          ))}
        </div>
      )}

      <div className="grid-preview-summary" role="status">
        <div>
          <span className="muted">预估单笔名义价值</span>
          <strong>{preview.notionalUsdc === '--' ? '--' : `${preview.notionalUsdc} ${quote}`}</strong>
        </div>
        <div>
          <span className="muted">预估合约张数</span>
          <strong>{preview.quantity}</strong>
        </div>
        <div>
          <span className="muted">初始止损预估 ({preview.atrEstimated ? '按 1.5% ATR 估算' : `ATR=${preview.atrValue}`})</span>
          <strong>
            {preview.stopDistance ? (
              direction === 'SHORT'
                ? `空 ${preview.shortStopPrice ?? '--'} (+${preview.stopDistancePct ?? '--'}%)`
                : direction === 'BOTH'
                  ? `多 ${preview.longStopPrice ?? '--'} / 空 ${preview.shortStopPrice ?? '--'} (±${preview.stopDistancePct ?? '--'}%)`
                  : `多 ${preview.longStopPrice ?? '--'} (-${preview.stopDistancePct ?? '--'}%)`
            ) : '未配置'}
          </strong>
        </div>
        <div>
          <span className="muted">单笔最大止损 / 保证金 ({leverage ? `${leverage}x` : '--'})</span>
          <strong>
            {preview.maxLossUsdc ? `${preview.maxLossUsdc} ${quote}` : '--'}
            {preview.estimatedInitialMargin ? ` / ${preview.estimatedInitialMargin} ${quote}` : ''}
          </strong>
        </div>
      </div>

      <p className="muted" style={{ marginTop: 8, marginBottom: 0, fontSize: 12 }}>
        移动止损策略：{preview.trailingSummary}；防抖阈值：{hasDynamicStopUpdates(configSnapshot) ? `${configSnapshot.sl_update_debounce_pct}%` : `${configSnapshot.sl_update_debounce_pct}%（未启用动态止损时暂不触发）`}（所有信号仅在 K 线收盘时触发）。
      </p>
    </section>
  );
}
