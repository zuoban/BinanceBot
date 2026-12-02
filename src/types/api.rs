use super::{non_blank, AccountInfo, BotStatus, GridDirection, TradeRecord, TradingMode};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TradingPairView {
    #[serde(default)]
    pub(crate) strategy_id: String,
    #[serde(default)]
    pub(crate) strategy_type: crate::config::StrategyType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) strategy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) position_side: Option<String>,
    pub(crate) symbol: String,
    /// True when this pair has a stable /api/strategies/{id} (and /api/pairs/{symbol}) route.
    pub(crate) scoped: bool,
    pub(crate) status: BotStatus,
    pub(crate) mode: TradingMode,
    #[serde(default)]
    pub(crate) account_scope: String,
    pub(crate) grid_config: crate::config::GridConfigSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) martingale_config: Option<crate::config::MartingaleConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trend_config: Option<crate::config::TrendConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CreatedStrategyView {
    pub(crate) strategy_id: String,
    pub(crate) symbol: String,
    pub(crate) strategy_type: crate::config::StrategyType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OverviewPairView {
    pub(crate) scoped: bool,
    pub(crate) mode: TradingMode,
    pub(crate) snapshot: PairSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PairSummary {
    #[serde(default)]
    pub(crate) strategy_id: String,
    #[serde(default)]
    pub(crate) strategy_type: crate::config::StrategyType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) strategy_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) position_side: Option<String>,
    pub(crate) symbol: String,
    pub(crate) status: BotStatus,
    pub(crate) mode: TradingMode,
    #[serde(default)]
    pub(crate) account_scope: String,
    #[serde(default = "super::default_sync_interval_secs")]
    pub(crate) sync_interval_secs: u64,
    pub(crate) grid_config: crate::config::GridConfigSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) martingale_config: Option<crate::config::MartingaleConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) martingale_state: Option<super::MartingaleRuntimeSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trend_config: Option<crate::config::TrendConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trend_state: Option<super::TrendRuntimeSummary>,
    pub(crate) ticker: SummaryTicker,
    pub(crate) position: SummaryPosition,
    pub(crate) stats: SummaryStats,
    pub(crate) today_trade_counts: Option<TodayTradeCounts>,
    pub(crate) account: AccountInfo,
    pub(crate) account_cny_rate: Option<crate::fx::CnyRate>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SummaryTicker {
    pub(crate) mark_price: Decimal,
    pub(crate) mark_update_time: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SummaryPosition {
    pub(crate) size: Decimal,
    pub(crate) entry_price: Decimal,
    pub(crate) mark_price: Decimal,
    pub(crate) unrealized_pnl: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SummaryStats {
    pub(crate) total_realized_pnl: Decimal,
    pub(crate) active_buy_orders: usize,
    pub(crate) active_sell_orders: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TodayTradeCounts {
    pub(crate) window_start: DateTime<Utc>,
    pub(crate) window_end: DateTime<Utc>,
    pub(crate) buy: u64,
    pub(crate) sell: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OverviewSnapshot {
    pub(crate) generated_at: DateTime<Utc>,
    /// Each account belongs to its pair snapshot and may represent the same wallet.
    /// Consumers must not sum account balances across pairs.
    pub(crate) pairs: Vec<OverviewPairView>,
    pub(crate) today_pnl: Option<TodayPnl>,
    pub(crate) recent_trades: Vec<TradeRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TodayPnlGroup {
    #[serde(default)]
    pub(crate) strategy_id: String,
    #[serde(default)]
    pub(crate) strategy_type: crate::config::StrategyType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) position_side: Option<String>,
    pub(crate) symbol: String,
    pub(crate) mode: TradingMode,
    pub(crate) realized_pnl: Decimal,
    pub(crate) pending_pnl_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TodayPnl {
    pub(crate) window_start: DateTime<Utc>,
    pub(crate) window_end: DateTime<Utc>,
    pub(crate) groups: Vec<TodayPnlGroup>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct UpdateGlobalConfigPayload {
    pub(crate) baseline_version: Option<String>,
    pub(crate) recv_window: Option<u64>,
    pub(crate) sync_interval_secs: Option<u64>,
    pub(crate) api_key: Option<String>,
    pub(crate) api_secret: Option<String>,
    #[serde(default)]
    pub(crate) clear_api_credentials: bool,
    #[serde(default)]
    pub(crate) force_skip_old_cancel: bool,
    #[serde(default)]
    pub(crate) clear_telegram_credentials: bool,
    pub(crate) telegram_enabled: Option<bool>,
    pub(crate) telegram_bot_token: Option<String>,
    pub(crate) telegram_chat_id: Option<String>,
    #[serde(default)]
    pub(crate) clear_ntfy_credentials: bool,
    pub(crate) ntfy_enabled: Option<bool>,
    pub(crate) ntfy_server_url: Option<String>,
    pub(crate) ntfy_topic: Option<String>,
    pub(crate) ntfy_token: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_decimal_update",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) paper_initial_balance: Option<Option<Decimal>>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_decimal_update",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) global_max_position_notional: Option<Option<Decimal>>,
    pub(crate) pause_on_zero_available_margin: Option<bool>,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_decimal_update",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) min_available_margin_pct: Option<Option<Decimal>>,
}

impl std::fmt::Debug for UpdateGlobalConfigPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            baseline_version,
            recv_window,
            sync_interval_secs,
            api_key,
            api_secret,
            clear_api_credentials,
            force_skip_old_cancel,
            clear_telegram_credentials,
            telegram_enabled,
            telegram_bot_token,
            telegram_chat_id,
            clear_ntfy_credentials,
            ntfy_enabled,
            ntfy_server_url,
            ntfy_topic,
            ntfy_token,
            paper_initial_balance,
            global_max_position_notional,
            pause_on_zero_available_margin,
            min_available_margin_pct,
        } = self;
        f.debug_struct("UpdateGlobalConfigPayload")
            .field("baseline_version", baseline_version)
            .field("recv_window", recv_window)
            .field("sync_interval_secs", sync_interval_secs)
            .field("api_key", &crate::config::redact_optional_secret(api_key))
            .field(
                "api_secret",
                &crate::config::redact_optional_secret(api_secret),
            )
            .field("clear_api_credentials", clear_api_credentials)
            .field("force_skip_old_cancel", force_skip_old_cancel)
            .field("clear_telegram_credentials", clear_telegram_credentials)
            .field("telegram_enabled", telegram_enabled)
            .field(
                "telegram_bot_token",
                &crate::config::redact_optional_secret(telegram_bot_token),
            )
            .field("telegram_chat_id", telegram_chat_id)
            .field("clear_ntfy_credentials", clear_ntfy_credentials)
            .field("ntfy_enabled", ntfy_enabled)
            .field("ntfy_server_url", ntfy_server_url)
            .field(
                "ntfy_topic",
                &crate::config::redact_optional_secret(ntfy_topic),
            )
            .field(
                "ntfy_token",
                &crate::config::redact_optional_secret(ntfy_token),
            )
            .field("paper_initial_balance", paper_initial_balance)
            .field("global_max_position_notional", global_max_position_notional)
            .field(
                "pause_on_zero_available_margin",
                pause_on_zero_available_margin,
            )
            .field("min_available_margin_pct", min_available_margin_pct)
            .finish()
    }
}

fn deserialize_optional_decimal_update<'de, D>(
    deserializer: D,
) -> Result<Option<Option<Decimal>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<Decimal>::deserialize(deserializer).map(Some)
}

#[inline]
fn has_non_blank(value: &Option<String>) -> bool {
    value.as_deref().is_some_and(|s| !s.trim().is_empty())
}

impl UpdateGlobalConfigPayload {
    pub(crate) fn validate_credential_updates(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !(self.clear_api_credentials
                && (has_non_blank(&self.api_key) || has_non_blank(&self.api_secret))),
            "清除 API 凭证时请勿同时提交新的 API Key 或 Secret"
        );
        anyhow::ensure!(
            !(self.clear_telegram_credentials
                && (has_non_blank(&self.telegram_bot_token)
                    || has_non_blank(&self.telegram_chat_id))),
            "清除 Telegram 凭证时请勿同时提交新的 Bot Token 或 Chat ID"
        );
        anyhow::ensure!(
            !(self.clear_ntfy_credentials
                && (has_non_blank(&self.ntfy_server_url)
                    || has_non_blank(&self.ntfy_topic)
                    || has_non_blank(&self.ntfy_token))),
            "清除 ntfy 凭证时请勿同时提交新的服务地址、Topic 或访问令牌"
        );
        anyhow::ensure!(
            self.clear_api_credentials
                || (has_non_blank(&self.api_key) == has_non_blank(&self.api_secret)),
            "更换或配置 API 凭证时请同时填写 API Key 和 Secret"
        );
        let changing_or_clearing_api = self.clear_api_credentials
            || (has_non_blank(&self.api_key) && has_non_blank(&self.api_secret));
        anyhow::ensure!(
            !self.force_skip_old_cancel || changing_or_clearing_api,
            "仅在更换或清除 API 凭证时允许强制跳过旧凭证撤单"
        );
        Ok(())
    }

    pub(crate) fn apply_to(self, config: &mut crate::config::GlobalConfig) {
        if let Some(value) = self.pause_on_zero_available_margin {
            config.pause_on_zero_available_margin = value;
        }
        if let Some(value) = self.min_available_margin_pct {
            config.min_available_margin_pct = value;
        }
        if let Some(value) = self.paper_initial_balance {
            config.paper_initial_balance = value;
        }
        if let Some(value) = self.global_max_position_notional {
            config.global_max_position_notional = value;
        }
        if let Some(value) = self.recv_window {
            config.recv_window = value;
        }
        if let Some(value) = self.sync_interval_secs {
            config.sync_interval_secs = value;
        }
        if self.clear_api_credentials {
            config.api_key.clear();
            config.api_secret.clear();
        } else {
            for (target, value) in [
                (&mut config.api_key, self.api_key),
                (&mut config.api_secret, self.api_secret),
            ] {
                if let Some(value) = non_blank(value) {
                    *target = value;
                }
            }
        }
        if let Some(enabled) = self.telegram_enabled {
            config.telegram.enabled = enabled;
        }
        if self.clear_telegram_credentials {
            config.telegram.bot_token.clear();
            config.telegram.chat_id.clear();
        } else {
            if let Some(value) = non_blank(self.telegram_bot_token) {
                config.telegram.bot_token = value;
            }
            if let Some(chat_id) = self.telegram_chat_id {
                config.telegram.chat_id = chat_id.trim().to_string();
            }
        }
        if let Some(enabled) = self.ntfy_enabled {
            config.ntfy.enabled = enabled;
        }
        if self.clear_ntfy_credentials {
            config.ntfy.server_url = crate::config::DEFAULT_NTFY_SERVER_URL.to_string();
            config.ntfy.topic.clear();
            config.ntfy.token.clear();
        } else {
            if let Some(server_url) = self.ntfy_server_url {
                let trimmed = server_url.trim();
                config.ntfy.server_url = if trimmed.is_empty() {
                    crate::config::DEFAULT_NTFY_SERVER_URL.to_string()
                } else {
                    trimmed.to_string()
                };
            }
            if let Some(topic) = self.ntfy_topic {
                config.ntfy.topic = topic.trim().to_string();
            }
            if let Some(token) = non_blank(self.ntfy_token) {
                config.ntfy.token = token;
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct WebGlobalConfigView {
    pub(crate) version: String,
    pub(crate) paper_initial_balance: Decimal,
    pub(crate) pause_on_zero_available_margin: bool,
    pub(crate) min_available_margin_pct: Option<Decimal>,
    pub(crate) global_max_position_notional: Option<Decimal>,
    pub(crate) recv_window: u64,
    pub(crate) sync_interval_secs: u64,
    pub(crate) has_api_key: bool,
    pub(crate) has_api_secret: bool,
    pub(crate) api_key_preview: String,
    pub(crate) telegram_enabled: bool,
    pub(crate) has_telegram_bot_token: bool,
    pub(crate) telegram_chat_id: String,
    pub(crate) ntfy_enabled: bool,
    pub(crate) ntfy_server_url: String,
    pub(crate) ntfy_topic: String,
    pub(crate) has_ntfy_token: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct UpdateConfigPayload {
    #[serde(default)]
    pub(crate) baseline_version: Option<String>,
    #[serde(default)]
    pub(crate) strategy_type: Option<crate::config::StrategyType>,
    #[serde(default)]
    pub(crate) strategy_name: Option<String>,
    pub(crate) symbol: String,
    #[serde(default)]
    pub(crate) direction: Option<GridDirection>,
    #[serde(default)]
    pub(crate) grid_interval: Decimal,
    #[serde(default)]
    pub(crate) order_amount_usdc: Decimal,
    #[serde(default)]
    pub(crate) buy_window: usize,
    #[serde(default)]
    pub(crate) sell_window: usize,
    #[serde(default)]
    pub(crate) martingale_config: Option<crate::config::MartingaleConfig>,
    #[serde(default)]
    pub(crate) trend_config: Option<crate::config::TrendConfig>,
    #[serde(default)]
    pub(crate) post_only: Option<bool>,
    /// Retired: the run mode now derives from API credentials. Rejected so a
    /// stale client cannot believe it is still switching modes.
    #[serde(default)]
    pub(crate) dry_run: Option<bool>,
    /// Retired: testnet mode was removed. Only rejected so a stale client
    /// cannot silently turn its testnet configuration into live trading.
    #[serde(default)]
    pub(crate) is_testnet: Option<bool>,
    #[serde(default)]
    pub(crate) recv_window: Option<u64>,
    pub(crate) sync_interval_secs: Option<u64>,
    pub(crate) api_key: Option<String>,
    pub(crate) api_secret: Option<String>,
    #[serde(default)]
    pub(crate) clear_api_credentials: bool,
    #[serde(default)]
    pub(crate) clear_telegram_credentials: bool,
    #[serde(default)]
    pub(crate) telegram_enabled: Option<bool>,
    pub(crate) telegram_bot_token: Option<String>,
    pub(crate) telegram_chat_id: Option<String>,
    #[serde(default)]
    pub(crate) clear_ntfy_credentials: bool,
    #[serde(default)]
    pub(crate) ntfy_enabled: Option<bool>,
    pub(crate) ntfy_server_url: Option<String>,
    pub(crate) ntfy_topic: Option<String>,
    pub(crate) ntfy_token: Option<String>,
    pub(crate) min_price: Option<Decimal>,
    pub(crate) max_price: Option<Decimal>,
    pub(crate) max_position_usdc: Option<Decimal>,
    #[serde(default)]
    pub(crate) pause_on_max_position: Option<bool>,
    #[serde(default)]
    pub(crate) cancel_opening_on_max_position: Option<bool>,
    /// Replaces the saved value; omitted or null clears it.
    #[serde(default)]
    pub(crate) min_liquidation_distance_pct: Option<Decimal>,
}

impl std::fmt::Debug for UpdateConfigPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            baseline_version,
            strategy_type,
            strategy_name,
            symbol,
            direction,
            grid_interval,
            order_amount_usdc,
            buy_window,
            sell_window,
            martingale_config,
            trend_config,
            post_only,
            dry_run,
            is_testnet,
            recv_window,
            sync_interval_secs,
            api_key,
            api_secret,
            clear_api_credentials,
            clear_telegram_credentials,
            telegram_enabled,
            telegram_bot_token,
            telegram_chat_id,
            clear_ntfy_credentials,
            ntfy_enabled,
            ntfy_server_url,
            ntfy_topic,
            ntfy_token,
            min_price,
            max_price,
            max_position_usdc,
            pause_on_max_position,
            cancel_opening_on_max_position,
            min_liquidation_distance_pct,
        } = self;
        f.debug_struct("UpdateConfigPayload")
            .field("baseline_version", baseline_version)
            .field("strategy_type", strategy_type)
            .field("strategy_name", strategy_name)
            .field("symbol", symbol)
            .field("direction", direction)
            .field("grid_interval", grid_interval)
            .field("order_amount_usdc", order_amount_usdc)
            .field("buy_window", buy_window)
            .field("sell_window", sell_window)
            .field("martingale_config", martingale_config)
            .field("trend_config", trend_config)
            .field("post_only", post_only)
            .field("dry_run", dry_run)
            .field("is_testnet", is_testnet)
            .field("recv_window", recv_window)
            .field("sync_interval_secs", sync_interval_secs)
            .field("api_key", &crate::config::redact_optional_secret(api_key))
            .field(
                "api_secret",
                &crate::config::redact_optional_secret(api_secret),
            )
            .field("clear_api_credentials", clear_api_credentials)
            .field("clear_telegram_credentials", clear_telegram_credentials)
            .field("telegram_enabled", telegram_enabled)
            .field(
                "telegram_bot_token",
                &crate::config::redact_optional_secret(telegram_bot_token),
            )
            .field("telegram_chat_id", telegram_chat_id)
            .field("clear_ntfy_credentials", clear_ntfy_credentials)
            .field("ntfy_enabled", ntfy_enabled)
            .field("ntfy_server_url", ntfy_server_url)
            .field(
                "ntfy_topic",
                &crate::config::redact_optional_secret(ntfy_topic),
            )
            .field(
                "ntfy_token",
                &crate::config::redact_optional_secret(ntfy_token),
            )
            .field("min_price", min_price)
            .field("max_price", max_price)
            .field("max_position_usdc", max_position_usdc)
            .field("pause_on_max_position", pause_on_max_position)
            .field(
                "cancel_opening_on_max_position",
                cancel_opening_on_max_position,
            )
            .field("min_liquidation_distance_pct", min_liquidation_distance_pct)
            .finish()
    }
}

impl UpdateConfigPayload {
    #[must_use]
    #[inline]
    pub(crate) fn has_global_updates(&self) -> bool {
        self.recv_window.is_some()
            || self.sync_interval_secs.is_some()
            || self.api_key.is_some()
            || self.api_secret.is_some()
            || self.clear_api_credentials
            || self.clear_telegram_credentials
            || self.telegram_enabled.is_some()
            || self.telegram_bot_token.is_some()
            || self.telegram_chat_id.is_some()
            || self.clear_ntfy_credentials
            || self.ntfy_enabled.is_some()
            || self.ntfy_server_url.is_some()
            || self.ntfy_topic.is_some()
            || self.ntfy_token.is_some()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WebConfigView {
    pub(crate) config_version: String,
    #[serde(default)]
    pub(crate) strategy_id: String,
    #[serde(default)]
    pub(crate) strategy_type: crate::config::StrategyType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) strategy_name: Option<String>,
    pub(crate) symbol: String,
    pub(crate) direction: GridDirection,
    pub(crate) grid_interval: Decimal,
    pub(crate) order_amount_usdc: Decimal,
    pub(crate) buy_window: usize,
    pub(crate) sell_window: usize,
    pub(crate) post_only: bool,
    pub(crate) recv_window: u64,
    pub(crate) sync_interval_secs: u64,
    pub(crate) has_api_key: bool,
    pub(crate) has_api_secret: bool,
    pub(crate) api_key_preview: String,
    pub(crate) telegram_enabled: bool,
    pub(crate) has_telegram_bot_token: bool,
    pub(crate) telegram_chat_id: String,
    pub(crate) ntfy_enabled: bool,
    pub(crate) ntfy_server_url: String,
    pub(crate) ntfy_topic: String,
    pub(crate) has_ntfy_token: bool,
    pub(crate) min_price: Option<Decimal>,
    pub(crate) max_price: Option<Decimal>,
    pub(crate) max_position_usdc: Option<Decimal>,
    pub(crate) pause_on_max_position: bool,
    pub(crate) cancel_opening_on_max_position: bool,
    pub(crate) min_liquidation_distance_pct: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) martingale_config: Option<crate::config::MartingaleConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trend_config: Option<crate::config::TrendConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tick_size: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) step_size: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) min_qty: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) min_notional: Option<Decimal>,
}
