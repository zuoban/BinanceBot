use super::exchange_preview::ExchangePreviewService;
use super::{json_ok, status_err, ApiResponse};
use crate::config::GridConfig;
use crate::strategy::backtest::{
    estimate_kline_count, fetch_klines_from_url_bounded, run_with_curve, validate_kline_interval,
    BacktestCurvePoint, BacktestParams, BacktestReport, Candle, DEFAULT_MAX_CURVE_POINTS,
    MAX_WEB_BACKTEST_CANDLES, MAX_WEB_BACKTEST_DAYS,
};
use crate::types::GridDirection;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::{Extension, Json};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};
use tracing::warn;

const BACKTEST_CONCURRENCY_LIMIT: usize = 2;
const BACKTEST_REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
const KLINE_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const KLINE_CACHE_MAX_ENTRIES: usize = 4;

fn default_interval() -> String {
    "5m".to_string()
}

fn default_days() -> u32 {
    7
}

fn default_maker_fee_rate() -> Decimal {
    dec!(0.0002)
}

fn default_capital() -> Decimal {
    dec!(1000)
}

#[derive(Debug, Deserialize)]
pub(super) struct BacktestRequest {
    symbol: String,
    direction: GridDirection,
    grid_interval: Decimal,
    order_amount_usdc: Decimal,
    buy_window: usize,
    sell_window: usize,
    #[serde(default)]
    min_price: Option<Decimal>,
    #[serde(default)]
    max_price: Option<Decimal>,
    #[serde(default)]
    max_position_usdc: Option<Decimal>,
    #[serde(default)]
    pause_on_max_position: bool,
    #[serde(default)]
    cancel_opening_on_max_position: bool,
    #[serde(default = "default_interval")]
    interval: String,
    #[serde(default = "default_days")]
    days: u32,
    #[serde(default = "default_maker_fee_rate")]
    maker_fee_rate: Decimal,
    #[serde(default)]
    funding_rate_8h: Decimal,
    #[serde(default = "default_capital")]
    capital: Decimal,
}

#[derive(Debug, Serialize)]
pub(super) struct BacktestResponse {
    pub(super) symbol: String,
    pub(super) direction: GridDirection,
    pub(super) interval: String,
    pub(super) days: u32,
    pub(super) capital: Decimal,
    pub(super) maker_fee_rate: Decimal,
    pub(super) funding_rate_8h: Decimal,
    pub(super) start_ms: i64,
    pub(super) end_ms: i64,
    pub(super) tick_size: Decimal,
    pub(super) step_size: Decimal,
    pub(super) min_qty: Decimal,
    pub(super) min_notional: Decimal,
    pub(super) report: BacktestReport,
    pub(super) curve: Vec<BacktestCurvePoint>,
    pub(super) cached_klines: bool,
    pub(super) warnings: Vec<String>,
}

struct CachedKlines {
    symbol: String,
    interval: String,
    days: u32,
    fetched_at: Instant,
    candles: Arc<Vec<Candle>>,
}

pub(super) struct BacktestService {
    preview: Arc<ExchangePreviewService>,
    klines_url: String,
    concurrency: Arc<Semaphore>,
    kline_cache: Mutex<Vec<CachedKlines>>,
}

impl BacktestService {
    pub(super) fn new(preview: Arc<ExchangePreviewService>) -> Arc<Self> {
        Self::with_klines_url(
            preview,
            "https://fapi.binance.com/fapi/v1/klines".to_string(),
        )
    }

    pub(super) fn with_klines_url(
        preview: Arc<ExchangePreviewService>,
        klines_url: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            preview,
            klines_url,
            concurrency: Arc::new(Semaphore::new(BACKTEST_CONCURRENCY_LIMIT)),
            kline_cache: Mutex::new(Vec::with_capacity(KLINE_CACHE_MAX_ENTRIES)),
        })
    }

    #[cfg(test)]
    pub(super) fn semaphore(&self) -> &Arc<Semaphore> {
        &self.concurrency
    }

    async fn load_candles(
        &self,
        symbol: &str,
        interval: &str,
        days: u32,
    ) -> Result<(Arc<Vec<Candle>>, bool), (StatusCode, String)> {
        {
            let mut cache = self.kline_cache.lock().await;
            cache.retain(|entry| entry.fetched_at.elapsed() < KLINE_CACHE_TTL);
            if let Some(hit) = cache.iter().find(|entry| {
                entry.symbol == symbol && entry.interval == interval && entry.days == days
            }) {
                return Ok((Arc::clone(&hit.candles), true));
            }
        }
        let end_ms = chrono::Utc::now().timestamp_millis();
        let start_ms = end_ms.saturating_sub(i64::from(days) * 24 * 60 * 60 * 1000);
        let candles = fetch_klines_from_url_bounded(
            &self.klines_url,
            symbol,
            interval,
            start_ms,
            end_ms,
            MAX_WEB_BACKTEST_CANDLES,
        )
        .await
        .map_err(|error| {
            let msg = error.to_string();
            if msg.contains("超过上限") {
                (StatusCode::BAD_REQUEST, msg)
            } else {
                warn!(%error, symbol, interval, days, "回测下载历史 K 线失败");
                (
                    StatusCode::BAD_GATEWAY,
                    "无法下载历史 K 线，请检查交易对与网络后重试".to_string(),
                )
            }
        })?;
        if candles.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "该时间范围内没有可用的历史 K 线数据".to_string(),
            ));
        }
        let arc_candles = Arc::new(candles);
        {
            let mut cache = self.kline_cache.lock().await;
            cache.retain(|entry| {
                entry.fetched_at.elapsed() < KLINE_CACHE_TTL
                    && !(entry.symbol == symbol && entry.interval == interval && entry.days == days)
            });
            if cache.len() >= KLINE_CACHE_MAX_ENTRIES {
                cache.remove(0);
            }
            cache.push(CachedKlines {
                symbol: symbol.to_string(),
                interval: interval.to_string(),
                days,
                fetched_at: Instant::now(),
                candles: Arc::clone(&arc_candles),
            });
        }
        Ok((arc_candles, false))
    }
}

struct ValidatedBacktestInput {
    symbol: String,
    interval: String,
    days: u32,
    grid: GridConfig,
    maker_fee_rate: Decimal,
    funding_rate_8h: Decimal,
    capital: Decimal,
}

fn validate_request(req: BacktestRequest) -> Result<ValidatedBacktestInput, String> {
    let symbol = req.symbol.trim().to_ascii_uppercase();
    crate::config::validate_symbol(&symbol).map_err(|e| e.to_string())?;
    let interval = req.interval.trim().to_string();
    validate_kline_interval(&interval).map_err(|e| e.to_string())?;
    if !(1..=MAX_WEB_BACKTEST_DAYS).contains(&req.days) {
        return Err(format!("回测天数必须在 1..={MAX_WEB_BACKTEST_DAYS} 之间"));
    }
    let estimated = estimate_kline_count(&interval, req.days)
        .ok_or_else(|| format!("不支持的 K 线周期: {interval}"))?;
    if estimated > MAX_WEB_BACKTEST_CANDLES as u64 {
        return Err(format!(
            "当前周期 ({interval}) 下 {} 天约需 {estimated} 根 K 线，超出在线回测上限（45,000 根）；请缩短天数或改用更大周期",
            req.days
        ));
    }
    if req.maker_fee_rate < Decimal::ZERO || req.maker_fee_rate >= Decimal::ONE {
        return Err("Maker 手续费率必须在 [0, 1) 范围内".to_string());
    }
    if req.funding_rate_8h.abs() > dec!(0.1) {
        return Err("资金费率绝对值不能超过 0.1（10%）".to_string());
    }
    if req.capital <= Decimal::ZERO || req.capital > dec!(1_000_000_000_000) {
        return Err("参考资金必须大于 0 且不超过允许上限".to_string());
    }
    let grid = GridConfig {
        direction: req.direction,
        grid_interval: req.grid_interval,
        order_amount_usdc: req.order_amount_usdc,
        buy_window: req.buy_window,
        sell_window: req.sell_window,
        post_only: true,
        min_price: req.min_price,
        max_price: req.max_price,
        max_position_usdc: req.max_position_usdc,
        pause_on_max_position: req.pause_on_max_position,
        cancel_opening_on_max_position: req.cancel_opening_on_max_position,
        min_liquidation_distance_pct: None,
    };
    grid.validate().map_err(|e| e.to_string())?;
    Ok(ValidatedBacktestInput {
        symbol,
        interval,
        days: req.days,
        grid,
        maker_fee_rate: req.maker_fee_rate,
        funding_rate_8h: req.funding_rate_8h,
        capital: req.capital,
    })
}

pub(super) async fn run_backtest_handler(
    Extension(service): Extension<Arc<BacktestService>>,
    payload: Result<Json<BacktestRequest>, JsonRejection>,
) -> (StatusCode, Json<ApiResponse<Option<BacktestResponse>>>) {
    let req = match payload {
        Ok(Json(req)) => req,
        Err(_) => return status_err(StatusCode::BAD_REQUEST, "回测参数格式无效，请检查输入"),
    };
    let input = match validate_request(req) {
        Ok(valid) => valid,
        Err(message) => return status_err(StatusCode::BAD_REQUEST, message),
    };
    let Ok(_permit) = service.concurrency.clone().try_acquire_owned() else {
        return status_err(
            StatusCode::TOO_MANY_REQUESTS,
            "当前已有回测任务正在运行，请稍后再试",
        );
    };
    let exec = async {
        let rules = service.preview.load_symbol_rules(&input.symbol).await?;
        if let Err(err) = rules.validate_grid_interval(input.grid.grid_interval) {
            return Err((StatusCode::BAD_REQUEST, err.to_string()));
        }
        let (candles, cached_klines) = service
            .load_candles(&input.symbol, &input.interval, input.days)
            .await?;
        let tick_size = rules.tick_size;
        let step_size = rules.step_size;
        let min_qty = rules.min_qty;
        let min_notional = rules.min_notional;
        let params = BacktestParams {
            grid: input.grid,
            rules,
            maker_fee_rate: input.maker_fee_rate,
            funding_rate_8h: input.funding_rate_8h,
            capital: input.capital,
            exit_floor_spacings: None,
        };
        let candles_bg = Arc::clone(&candles);
        let output = tokio::task::spawn_blocking(move || {
            run_with_curve(&params, &candles_bg, DEFAULT_MAX_CURVE_POINTS)
        })
        .await
        .map_err(|error| {
            warn!(%error, "回测计算任务异常终止");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "回测计算失败，请稍后重试".to_string(),
            )
        })?
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;

        let mut warnings = Vec::new();
        if output.report.fills == 0 {
            warnings.push(
                "本次回放没有任何成交。可能原因：每格数量按数量步长取整后低于最小下单量或最小名义金额、价格范围或网格间距将挂单挡在行情区间外，或期间价格未触及任一挂单档位。"
                    .to_string(),
            );
        }
        Ok(BacktestResponse {
            symbol: input.symbol,
            direction: input.grid.direction,
            interval: input.interval,
            days: input.days,
            capital: input.capital,
            maker_fee_rate: input.maker_fee_rate,
            funding_rate_8h: input.funding_rate_8h,
            start_ms: output.start_ms,
            end_ms: output.end_ms,
            tick_size,
            step_size,
            min_qty,
            min_notional,
            report: output.report,
            curve: output.curve,
            cached_klines,
            warnings,
        })
    };

    match tokio::time::timeout(BACKTEST_REQUEST_TIMEOUT, exec).await {
        Ok(Ok(response)) => (StatusCode::OK, json_ok(Some(response))),
        Ok(Err((status, message))) => status_err(status, message),
        Err(_) => status_err(
            StatusCode::GATEWAY_TIMEOUT,
            "回测请求超时，请尝试缩短天数或改用更大的 K 线周期",
        ),
    }
}
