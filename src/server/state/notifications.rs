use super::AppState;
use crate::sync_ext::MutexUnpoisonedExt;
use crate::telegram::{
    DualLegAnomalyAlert, HedgeModeAlert, MartingaleRoundNotification, ReverseNotification,
    TradeNotificationContext, TrendTradeNotification,
};
use crate::types::{GridDirection, HourlyTradeStats, TradeRecord};
use chrono::Utc;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::warn;

const MAX_INFLIGHT_NOTIFICATIONS: usize = 8;
const NOTIFICATION_MAX_ATTEMPTS: usize = 3;
const ALERT_STORM_COOLDOWN: Duration = Duration::from_secs(60);

static NOTIFICATION_SEMAPHORE: Semaphore = Semaphore::const_new(MAX_INFLIGHT_NOTIFICATIONS);
static ALERT_DEDUP_STATE: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn should_emit_incident_alert(key: &str) -> bool {
    let now = Instant::now();
    let mut map = ALERT_DEDUP_STATE.lock_unpoisoned();
    if map.len() > 256 {
        map.retain(|_, ts| now.duration_since(*ts) < ALERT_STORM_COOLDOWN);
    }
    if map
        .get(key)
        .is_some_and(|prev| now.duration_since(*prev) < ALERT_STORM_COOLDOWN)
    {
        return false;
    }
    map.insert(key.to_string(), now);
    true
}

async fn deliver_with_retry<F, Fut>(
    is_telegram: bool,
    state: Arc<AppState>,
    log_prefix: &'static str,
    mut send_fn: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let Ok(_permit) = NOTIFICATION_SEMAPHORE.acquire().await else {
        return;
    };
    let mut delay = Duration::from_millis(250);
    for attempt in 1..=NOTIFICATION_MAX_ATTEMPTS {
        match send_fn().await {
            Ok(()) => return,
            Err(err) if attempt < NOTIFICATION_MAX_ATTEMPTS => {
                warn!(attempt, "{log_prefix} (retrying): {err}");
                tokio::time::sleep(delay).await;
                delay = (delay * 3).min(Duration::from_secs(3));
            }
            Err(err) => {
                if is_telegram {
                    crate::metrics::NOTIFICATION_FAILURES_TELEGRAM.inc();
                } else {
                    crate::metrics::NOTIFICATION_FAILURES_NTFY.inc();
                }
                warn!("{log_prefix}: {err}");
                state.add_log("WARN", format!("{log_prefix}: {err}")).await;
                return;
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct NotificationChannels {
    pub(crate) telegram: crate::config::TelegramConfig,
    pub(crate) ntfy: crate::config::NtfyConfig,
}

impl NotificationChannels {
    pub(crate) fn from_app(config: &crate::config::AppConfig) -> Self {
        Self {
            telegram: config.telegram.clone(),
            ntfy: config.ntfy.clone(),
        }
    }

    pub(crate) fn from_global(config: &crate::config::GlobalConfig) -> Self {
        Self {
            telegram: config.telegram.clone(),
            ntfy: config.ntfy.clone(),
        }
    }

    pub(crate) fn any_enabled(&self) -> bool {
        self.telegram.enabled || self.ntfy.enabled
    }
}

impl AppState {
    pub(super) async fn trade_notification_stats(
        &self,
        trade: &TradeRecord,
    ) -> Option<HourlyTradeStats> {
        let strategy_id = trade
            .strategy_id
            .clone()
            .unwrap_or_else(|| self.strategy_id().to_string());
        let mode = trade.mode;
        let timestamp = trade.timestamp;
        match self
            .db
            .run_blocking(move |db| {
                db.get_hourly_trade_stats_for_strategy(&strategy_id, mode, timestamp)
            })
            .await
        {
            Ok(stats) => Some(stats),
            Err(error) => {
                warn!("Could not load trade notification counts: {}", error);
                None
            }
        }
    }

    pub(super) async fn spawn_trade_notifications(
        self: &Arc<Self>,
        channels: NotificationChannels,
        trade: TradeRecord,
        notification_stats: Option<HourlyTradeStats>,
        direction: GridDirection,
        sync_interval_secs: u64,
    ) {
        let position = self.position.read().await.clone();
        let ticker = self.ticker.read().await.clone();
        let strategy_type = trade
            .strategy_type
            .unwrap_or(crate::config::StrategyType::Grid);
        let order_role = (strategy_type != crate::config::StrategyType::Grid
            && !trade.note.trim().is_empty())
        .then(|| trade.note.trim().to_string());
        let context = Arc::new(
            TradeNotificationContext::for_trade(
                &trade,
                notification_stats.as_ref(),
                Utc::now(),
                sync_interval_secs,
            )
            .with_position(&trade, &position, &ticker)
            .with_direction(direction)
            .with_strategy_context(strategy_type, order_role),
        );
        let trade = Arc::new(trade);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let trade = Arc::clone(&trade);
            let context = Arc::clone(&context);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram 成交通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let trade = Arc::clone(&trade);
                    let context = Arc::clone(&context);
                    async move {
                        notifier
                            .send_trade_notification(&telegram, &trade, &context)
                            .await
                    }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let trade = Arc::clone(&trade);
            let context = Arc::clone(&context);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy 成交通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let trade = Arc::clone(&trade);
                    let context = Arc::clone(&context);
                    async move {
                        notifier
                            .send_trade_notification(&ntfy, &trade, &context)
                            .await
                    }
                },
            ));
        }
    }

    pub(super) async fn closing_trade_notification_target(
        &self,
        trade: &TradeRecord,
    ) -> Option<(NotificationChannels, GridDirection, u64)> {
        let config = self.config.read().await;
        if config.strategy_type() != crate::config::StrategyType::Grid {
            return None;
        }
        let channels = NotificationChannels::from_app(&config);
        (channels.any_enabled()
            && !trade.is_reverse_trade()
            && trade.symbol == config.exchange.symbol
            && trade.mode == config.exchange.trading_mode()
            && trade.side == config.grid.direction.closing_side())
        .then(|| {
            (
                channels,
                config.grid.direction,
                config.exchange.sync_interval_secs,
            )
        })
    }

    pub(crate) async fn notify_hedge_mode_alert(self: &Arc<Self>, alert: HedgeModeAlert) {
        let dedup_key = format!("hedge_mode:{}:{}", self.strategy_id(), alert.symbol);
        if !should_emit_incident_alert(&dedup_key) {
            return;
        }
        let channels = {
            let config = self.config.read().await;
            NotificationChannels::from_app(&config)
        };
        if !channels.any_enabled() {
            return;
        }
        let payload = Arc::new(alert);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram 双向持仓告警发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_hedge_mode_alert(&telegram, &payload).await }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy 双向持仓告警发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_hedge_mode_alert(&ntfy, &payload).await }
                },
            ));
        }
    }

    pub(crate) async fn notify_dual_leg_anomaly(self: &Arc<Self>, alert: DualLegAnomalyAlert) {
        let dedup_key = format!("dual_leg:{}:{}", self.strategy_id(), alert.symbol);
        if !should_emit_incident_alert(&dedup_key) {
            return;
        }
        let channels = {
            let config = self.config.read().await;
            NotificationChannels::from_app(&config)
        };
        if !channels.any_enabled() {
            return;
        }
        let payload = Arc::new(alert);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram 双向持仓异常告警发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let payload = Arc::clone(&payload);
                    async move {
                        notifier
                            .send_dual_leg_anomaly_alert(&telegram, &payload)
                            .await
                    }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy 双向持仓异常告警发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_dual_leg_anomaly_alert(&ntfy, &payload).await }
                },
            ));
        }
    }

    pub(crate) async fn notify_reverse_result(self: &Arc<Self>, notification: ReverseNotification) {
        let channels = {
            let config = self.config.read().await;
            NotificationChannels::from_app(&config)
        };
        if !channels.any_enabled() {
            return;
        }
        let payload = Arc::new(notification);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram 反手通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let payload = Arc::clone(&payload);
                    async move {
                        notifier
                            .send_reverse_notification(&telegram, &payload)
                            .await
                    }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy 反手通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_reverse_notification(&ntfy, &payload).await }
                },
            ));
        }
    }

    pub(crate) async fn notify_martingale_round(
        self: &Arc<Self>,
        notification: MartingaleRoundNotification,
    ) {
        let channels = {
            let config = self.config.read().await;
            NotificationChannels::from_app(&config)
        };
        if !channels.any_enabled() {
            return;
        }
        let payload = Arc::new(notification);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram 马丁轮次通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let payload = Arc::clone(&payload);
                    async move {
                        notifier
                            .send_martingale_round_notification(&telegram, &payload)
                            .await
                    }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy 马丁轮次通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let payload = Arc::clone(&payload);
                    async move {
                        notifier
                            .send_martingale_round_notification(&ntfy, &payload)
                            .await
                    }
                },
            ));
        }
    }

    pub(crate) async fn notify_trend_event(self: &Arc<Self>, notification: TrendTradeNotification) {
        let channels = {
            let config = self.config.read().await;
            NotificationChannels::from_app(&config)
        };
        if !channels.any_enabled() {
            return;
        }
        let payload = Arc::new(notification);
        if channels.telegram.enabled {
            let notifier = self.telegram_notifier.clone();
            let telegram = channels.telegram;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                true,
                state,
                "Telegram CTA 趋势通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let telegram = telegram.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_trend_notification(&telegram, &payload).await }
                },
            ));
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(deliver_with_retry(
                false,
                state,
                "ntfy CTA 趋势通知发送失败",
                move || {
                    let notifier = notifier.clone();
                    let ntfy = ntfy.clone();
                    let payload = Arc::clone(&payload);
                    async move { notifier.send_trend_notification(&ntfy, &payload).await }
                },
            ));
        }
    }

    pub(super) async fn notify_verified_closing_trade(
        self: &Arc<Self>,
        mut trade: TradeRecord,
        target: (NotificationChannels, GridDirection, u64),
    ) {
        let (channels, direction, sync_interval_secs) = target;
        let notification_stats = self.trade_notification_stats(&trade).await;
        trade.pnl_verified = true;
        self.spawn_trade_notifications(
            channels,
            trade,
            notification_stats,
            direction,
            sync_interval_secs,
        )
        .await;
    }
}
