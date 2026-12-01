use super::AppState;
use crate::telegram::{
    DualLegAnomalyAlert, HedgeModeAlert, MartingaleRoundNotification, ReverseNotification,
    TradeNotificationContext, TrendTradeNotification,
};
use crate::types::{GridDirection, HourlyTradeStats, TradeRecord};
use chrono::Utc;
use std::sync::Arc;
use tracing::warn;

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
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_trade_notification(&telegram, &trade, &context)
                    .await
                {
                    warn!("Failed to send Telegram trade notification: {}", err);
                    state
                        .add_log("WARN", format!("Telegram 成交通知发送失败: {}", err))
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let trade = Arc::clone(&trade);
            let context = Arc::clone(&context);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_trade_notification(&ntfy, &trade, &context)
                    .await
                {
                    warn!("Failed to send ntfy trade notification: {}", err);
                    state
                        .add_log("WARN", format!("ntfy 成交通知发送失败: {}", err))
                        .await;
                }
            });
        }
    }

    pub(super) async fn closing_trade_notification_target(
        &self,
        trade: &TradeRecord,
    ) -> Option<(NotificationChannels, GridDirection, u64)> {
        let config = self.config.read().await;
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
            tokio::spawn(async move {
                if let Err(err) = notifier.send_hedge_mode_alert(&telegram, &payload).await {
                    warn!("Failed to send Telegram hedge-mode alert: {}", err);
                    state
                        .add_log("WARN", format!("Telegram 双向持仓告警发送失败: {}", err))
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier.send_hedge_mode_alert(&ntfy, &payload).await {
                    warn!("Failed to send ntfy hedge-mode alert: {}", err);
                    state
                        .add_log("WARN", format!("ntfy 双向持仓告警发送失败: {}", err))
                        .await;
                }
            });
        }
    }

    pub(crate) async fn notify_dual_leg_anomaly(self: &Arc<Self>, alert: DualLegAnomalyAlert) {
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
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_dual_leg_anomaly_alert(&telegram, &payload)
                    .await
                {
                    warn!("Failed to send Telegram dual-leg alert: {}", err);
                    state
                        .add_log(
                            "WARN",
                            format!("Telegram 双向持仓异常告警发送失败: {}", err),
                        )
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier.send_dual_leg_anomaly_alert(&ntfy, &payload).await {
                    warn!("Failed to send ntfy dual-leg alert: {}", err);
                    state
                        .add_log("WARN", format!("ntfy 双向持仓异常告警发送失败: {}", err))
                        .await;
                }
            });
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
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_reverse_notification(&telegram, &payload)
                    .await
                {
                    warn!("Failed to send Telegram reverse notification: {}", err);
                    state
                        .add_log("WARN", format!("Telegram 反手通知发送失败: {}", err))
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier.send_reverse_notification(&ntfy, &payload).await {
                    warn!("Failed to send ntfy reverse notification: {}", err);
                    state
                        .add_log("WARN", format!("ntfy 反手通知发送失败: {}", err))
                        .await;
                }
            });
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
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_martingale_round_notification(&telegram, &payload)
                    .await
                {
                    warn!(
                        "Failed to send Telegram martingale round notification: {}",
                        err
                    );
                    state
                        .add_log("WARN", format!("Telegram 马丁轮次通知发送失败: {}", err))
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier
                    .send_martingale_round_notification(&ntfy, &payload)
                    .await
                {
                    warn!("Failed to send ntfy martingale round notification: {}", err);
                    state
                        .add_log("WARN", format!("ntfy 马丁轮次通知发送失败: {}", err))
                        .await;
                }
            });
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
            tokio::spawn(async move {
                if let Err(err) = notifier.send_trend_notification(&telegram, &payload).await {
                    warn!("Failed to send Telegram trend notification: {}", err);
                    state
                        .add_log("WARN", format!("Telegram CTA 趋势通知发送失败: {}", err))
                        .await;
                }
            });
        }
        if channels.ntfy.enabled {
            let notifier = self.ntfy_notifier.clone();
            let ntfy = channels.ntfy;
            let payload = Arc::clone(&payload);
            let state = Arc::clone(self);
            tokio::spawn(async move {
                if let Err(err) = notifier.send_trend_notification(&ntfy, &payload).await {
                    warn!("Failed to send ntfy trend notification: {}", err);
                    state
                        .add_log("WARN", format!("ntfy CTA 趋势通知发送失败: {}", err))
                        .await;
                }
            });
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
