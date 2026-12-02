use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

pub const DEFAULT_NTFY_SERVER_URL: &str = "https://ntfy.sh";

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct ConfigVersionConflict(pub &'static str);
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyType {
    #[default]
    Grid,
    Martingale,
    Trend,
}

impl StrategyType {
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Grid => "grid",
            Self::Martingale => "martingale",
            Self::Trend => "trend",
        }
    }

    pub fn from_db(value: &str) -> anyhow::Result<Self> {
        match value {
            "grid" => Ok(Self::Grid),
            "martingale" => Ok(Self::Martingale),
            "trend" => Ok(Self::Trend),
            _ => anyhow::bail!("Unknown strategy type in database: {value:?}"),
        }
    }

    #[must_use]
    #[inline]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::Grid => "网格",
            Self::Martingale => "马丁",
            Self::Trend => "趋势",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum PositionLegScope {
    Long,
    Short,
    Both,
}

impl PositionLegScope {
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Long => "LONG",
            Self::Short => "SHORT",
            Self::Both => "BOTH",
        }
    }

    pub fn from_db(value: &str) -> anyhow::Result<Self> {
        match value {
            "LONG" => Ok(Self::Long),
            "SHORT" => Ok(Self::Short),
            "BOTH" => Ok(Self::Both),
            _ => anyhow::bail!("Unknown position leg scope: {value:?}"),
        }
    }

    #[must_use]
    #[inline]
    pub const fn conflicts_with(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Both, _)
                | (_, Self::Both)
                | (Self::Long, Self::Long)
                | (Self::Short, Self::Short)
        )
    }

    #[must_use]
    #[inline]
    pub fn matches_exchange_side(self, side: &str) -> bool {
        let upper = side.trim();
        match self {
            Self::Long => upper.eq_ignore_ascii_case("LONG"),
            Self::Short => upper.eq_ignore_ascii_case("SHORT"),
            Self::Both => upper.eq_ignore_ascii_case("LONG") || upper.eq_ignore_ascii_case("SHORT"),
        }
    }

    #[must_use]
    #[inline]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::Long => "做多 (LONG)",
            Self::Short => "做空 (SHORT)",
            Self::Both => "双向 (LONG / SHORT)",
        }
    }
}

impl From<crate::types::GridDirection> for PositionLegScope {
    fn from(direction: crate::types::GridDirection) -> Self {
        match direction {
            crate::types::GridDirection::Long => Self::Long,
            crate::types::GridDirection::Short => Self::Short,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MartingaleBaseOrderType {
    #[default]
    Market,
    Limit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RsiFilterConfig {
    pub interval: String,
    pub period: usize,
    pub threshold: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrendEmaFilterConfig {
    pub interval: String,
    pub period: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdxFilterConfig {
    pub period: usize,
    pub min_adx: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MartingaleConfig {
    #[serde(default)]
    pub direction: crate::types::GridDirection,
    #[serde(default = "default_martingale_base_order_usdc")]
    pub base_order_usdc: Decimal,
    #[serde(default = "default_martingale_safety_order_usdc")]
    pub safety_order_usdc: Decimal,
    #[serde(default = "default_martingale_max_safety_orders")]
    pub max_safety_orders: usize,
    #[serde(default = "default_martingale_price_deviation_pct")]
    pub price_deviation_pct: Decimal,
    #[serde(default = "default_martingale_step_scale")]
    pub step_scale: Decimal,
    #[serde(default = "default_martingale_volume_scale")]
    pub volume_scale: Decimal,
    #[serde(default = "default_martingale_active_safety_window")]
    pub active_safety_window: usize,
    #[serde(default = "default_martingale_take_profit_pct")]
    pub take_profit_pct: Decimal,
    #[serde(default)]
    pub trailing_tp_callback_pct: Option<Decimal>,
    #[serde(default = "default_martingale_stop_loss_pct")]
    pub stop_loss_pct: Option<Decimal>,
    #[serde(default = "default_true")]
    pub stop_after_stop_loss: bool,
    #[serde(default = "default_true")]
    pub auto_restart: bool,
    #[serde(default)]
    pub entry_rsi: Option<RsiFilterConfig>,
    #[serde(default)]
    pub trend_ema_filter: Option<TrendEmaFilterConfig>,
    #[serde(default)]
    pub stop_loss_cooldown_bars: usize,
    #[serde(default)]
    pub base_order_type: MartingaleBaseOrderType,
    #[serde(default = "default_true")]
    pub post_only_safety: bool,
    #[serde(default = "default_martingale_max_position_usdc")]
    pub max_position_usdc: Option<Decimal>,
    #[serde(default)]
    pub min_liquidation_distance_pct: Option<Decimal>,
}

fn default_martingale_base_order_usdc() -> Decimal {
    dec!(100)
}
fn default_martingale_safety_order_usdc() -> Decimal {
    dec!(100)
}
fn default_martingale_max_safety_orders() -> usize {
    5
}
fn default_martingale_price_deviation_pct() -> Decimal {
    dec!(1.5)
}
fn default_martingale_step_scale() -> Decimal {
    dec!(1.2)
}
fn default_martingale_volume_scale() -> Decimal {
    dec!(1.5)
}
fn default_martingale_active_safety_window() -> usize {
    3
}
fn default_martingale_take_profit_pct() -> Decimal {
    dec!(1.2)
}
fn default_martingale_stop_loss_pct() -> Option<Decimal> {
    Some(dec!(15.0))
}
fn default_martingale_max_position_usdc() -> Option<Decimal> {
    Some(dec!(2000))
}

impl Default for MartingaleConfig {
    fn default() -> Self {
        Self {
            direction: crate::types::GridDirection::Long,
            base_order_usdc: default_martingale_base_order_usdc(),
            safety_order_usdc: default_martingale_safety_order_usdc(),
            max_safety_orders: default_martingale_max_safety_orders(),
            price_deviation_pct: default_martingale_price_deviation_pct(),
            step_scale: default_martingale_step_scale(),
            volume_scale: default_martingale_volume_scale(),
            active_safety_window: default_martingale_active_safety_window(),
            take_profit_pct: default_martingale_take_profit_pct(),
            trailing_tp_callback_pct: None,
            stop_loss_pct: default_martingale_stop_loss_pct(),
            stop_after_stop_loss: true,
            auto_restart: true,
            entry_rsi: None,
            trend_ema_filter: None,
            stop_loss_cooldown_bars: 0,
            base_order_type: MartingaleBaseOrderType::Market,
            post_only_safety: true,
            max_position_usdc: default_martingale_max_position_usdc(),
            min_liquidation_distance_pct: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TrendDirectionMode {
    #[default]
    Long,
    Short,
    Both,
}

impl TrendDirectionMode {
    #[must_use]
    #[inline]
    pub const fn leg_scope(self) -> PositionLegScope {
        match self {
            Self::Long => PositionLegScope::Long,
            Self::Short => PositionLegScope::Short,
            Self::Both => PositionLegScope::Both,
        }
    }

    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Long => "LONG",
            Self::Short => "SHORT",
            Self::Both => "BOTH",
        }
    }

    #[must_use]
    #[inline]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::Long => "只做多",
            Self::Short => "只做空",
            Self::Both => "双向反手",
        }
    }

    #[must_use]
    #[inline]
    pub const fn default_grid_direction(self) -> crate::types::GridDirection {
        match self {
            Self::Short => crate::types::GridDirection::Short,
            Self::Long | Self::Both => crate::types::GridDirection::Long,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SupertrendStopMode {
    SupertrendBand,
    FixedAtrMult,
    #[default]
    TighterOfBoth,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "template", rename_all = "snake_case")]
pub enum TrendTemplateConfig {
    Donchian {
        #[serde(default = "default_donchian_entry")]
        entry_period: usize,
        #[serde(default = "default_donchian_exit")]
        exit_period: usize,
        #[serde(default = "default_donchian_filter_ema")]
        filter_ema_period: Option<usize>,
    },
    DualEma {
        #[serde(default = "default_ema_fast")]
        fast_period: usize,
        #[serde(default = "default_ema_slow")]
        slow_period: usize,
        #[serde(default = "default_ema_spread")]
        min_spread_pct: Decimal,
        #[serde(default = "default_ema_cooldown")]
        cooldown_bars: usize,
    },
    Supertrend {
        #[serde(default = "default_supertrend_atr")]
        atr_period: usize,
        #[serde(default = "default_supertrend_mult")]
        multiplier: Decimal,
        #[serde(default)]
        stop_mode: SupertrendStopMode,
    },
}

impl Default for TrendTemplateConfig {
    fn default() -> Self {
        Self::Donchian {
            entry_period: default_donchian_entry(),
            exit_period: default_donchian_exit(),
            filter_ema_period: default_donchian_filter_ema(),
        }
    }
}

impl TrendTemplateConfig {
    #[must_use]
    #[inline]
    pub const fn label_zh(&self) -> &'static str {
        match self {
            Self::Donchian { .. } => "唐奇安突破",
            Self::DualEma { .. } => "双 EMA 交叉",
            Self::Supertrend { .. } => "Supertrend",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TrendSizingMode {
    FixedNotional {
        #[serde(default = "default_trend_order_usdc")]
        order_usdc: Decimal,
    },
    FixedRiskAtr {
        #[serde(default = "default_trend_risk_usdc")]
        risk_usdc: Decimal,
        #[serde(default = "default_trend_atr_period")]
        atr_period: usize,
        #[serde(default = "default_trend_stop_atr_mult_val")]
        stop_atr_mult: Decimal,
        #[serde(default = "default_trend_max_position_val")]
        max_position_usdc: Decimal,
    },
}

impl Default for TrendSizingMode {
    fn default() -> Self {
        Self::FixedNotional {
            order_usdc: default_trend_order_usdc(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrendConfig {
    #[serde(default)]
    pub direction: TrendDirectionMode,
    #[serde(default = "default_trend_kline_interval")]
    pub kline_interval: String,
    #[serde(default)]
    pub template: TrendTemplateConfig,
    #[serde(default)]
    pub sizing: TrendSizingMode,
    #[serde(default = "default_trend_atr_period")]
    pub atr_period: usize,
    #[serde(default = "default_trend_stop_atr_mult")]
    pub stop_atr_mult: Option<Decimal>,
    #[serde(default = "default_trend_trailing_activation_pct")]
    pub trailing_activation_pct: Option<Decimal>,
    #[serde(default = "default_trend_trailing_callback_pct")]
    pub trailing_callback_pct: Option<Decimal>,
    #[serde(default)]
    pub trailing_atr_mult: Option<Decimal>,
    #[serde(default = "default_trend_sl_debounce_pct")]
    pub sl_update_debounce_pct: Decimal,
    #[serde(default = "default_trend_max_position_usdc")]
    pub max_position_usdc: Option<Decimal>,
    #[serde(default)]
    pub min_liquidation_distance_pct: Option<Decimal>,
    #[serde(default)]
    pub adx_filter: Option<AdxFilterConfig>,
}

fn default_donchian_entry() -> usize {
    20
}
fn default_donchian_exit() -> usize {
    10
}
fn default_donchian_filter_ema() -> Option<usize> {
    Some(100)
}
fn default_ema_fast() -> usize {
    12
}
fn default_ema_slow() -> usize {
    26
}
fn default_ema_spread() -> Decimal {
    dec!(0.1)
}
fn default_ema_cooldown() -> usize {
    1
}
fn default_supertrend_atr() -> usize {
    10
}
fn default_supertrend_mult() -> Decimal {
    dec!(3.0)
}
fn default_trend_order_usdc() -> Decimal {
    dec!(200)
}
fn default_trend_risk_usdc() -> Decimal {
    dec!(25)
}
fn default_trend_atr_period() -> usize {
    14
}
fn default_trend_stop_atr_mult_val() -> Decimal {
    dec!(2.5)
}
fn default_trend_stop_atr_mult() -> Option<Decimal> {
    Some(dec!(2.5))
}
fn default_trend_trailing_activation_pct() -> Option<Decimal> {
    Some(dec!(2.0))
}
fn default_trend_trailing_callback_pct() -> Option<Decimal> {
    Some(dec!(1.0))
}
fn default_trend_sl_debounce_pct() -> Decimal {
    dec!(0.3)
}
fn default_trend_max_position_val() -> Decimal {
    dec!(1000)
}
fn default_trend_max_position_usdc() -> Option<Decimal> {
    Some(dec!(1000))
}
fn default_trend_kline_interval() -> String {
    "1h".to_string()
}

impl Default for TrendConfig {
    fn default() -> Self {
        Self {
            direction: TrendDirectionMode::default(),
            kline_interval: default_trend_kline_interval(),
            template: TrendTemplateConfig::default(),
            sizing: TrendSizingMode::default(),
            atr_period: default_trend_atr_period(),
            stop_atr_mult: default_trend_stop_atr_mult(),
            trailing_activation_pct: default_trend_trailing_activation_pct(),
            trailing_callback_pct: default_trend_trailing_callback_pct(),
            trailing_atr_mult: None,
            sl_update_debounce_pct: default_trend_sl_debounce_pct(),
            max_position_usdc: default_trend_max_position_usdc(),
            min_liquidation_distance_pct: None,
            adx_filter: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StrategyConfig {
    Grid(GridConfig),
    Martingale(MartingaleConfig),
    Trend(TrendConfig),
}

impl StrategyConfig {
    #[must_use]
    #[inline]
    pub const fn strategy_type(&self) -> StrategyType {
        match self {
            Self::Grid(_) => StrategyType::Grid,
            Self::Martingale(_) => StrategyType::Martingale,
            Self::Trend(_) => StrategyType::Trend,
        }
    }

    #[must_use]
    #[inline]
    pub const fn leg_scope(&self) -> PositionLegScope {
        match self {
            Self::Grid(grid) => match grid.direction {
                crate::types::GridDirection::Long => PositionLegScope::Long,
                crate::types::GridDirection::Short => PositionLegScope::Short,
            },
            Self::Martingale(m) => match m.direction {
                crate::types::GridDirection::Long => PositionLegScope::Long,
                crate::types::GridDirection::Short => PositionLegScope::Short,
            },
            Self::Trend(t) => t.direction.leg_scope(),
        }
    }

    #[must_use]
    #[inline]
    pub const fn as_grid(&self) -> Option<&GridConfig> {
        match self {
            Self::Grid(grid) => Some(grid),
            Self::Martingale(_) | Self::Trend(_) => None,
        }
    }

    #[must_use]
    #[inline]
    pub const fn as_martingale(&self) -> Option<&MartingaleConfig> {
        match self {
            Self::Martingale(martingale) => Some(martingale),
            Self::Grid(_) | Self::Trend(_) => None,
        }
    }

    #[must_use]
    #[inline]
    pub const fn as_trend(&self) -> Option<&TrendConfig> {
        match self {
            Self::Trend(trend) => Some(trend),
            Self::Grid(_) | Self::Martingale(_) => None,
        }
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        match self {
            Self::Grid(grid) => grid.validate(),
            Self::Martingale(martingale) => martingale.validate(),
            Self::Trend(trend) => trend.validate(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyInstanceConfig {
    pub id: String,
    pub symbol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub strategy: StrategyConfig,
}

impl StrategyInstanceConfig {
    #[must_use]
    pub fn new(id: String, symbol: String, name: Option<String>, strategy: StrategyConfig) -> Self {
        Self {
            id,
            symbol,
            name: normalized_strategy_name(name),
            strategy,
        }
    }

    #[must_use]
    pub fn new_grid(id: String, symbol: String, name: Option<String>, grid: GridConfig) -> Self {
        Self::new(id, symbol, name, StrategyConfig::Grid(grid))
    }
}

#[must_use]
pub fn normalized_strategy_name(name: Option<String>) -> Option<String> {
    name.map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Generate a non-reusable URL-safe strategy ID for newly created instances.
#[must_use]
pub fn new_strategy_id() -> String {
    let mut uuid_buf = [0u8; 32];
    let uuid = uuid::Uuid::new_v4().simple().encode_lower(&mut uuid_buf);
    format!("st_{}", &uuid[..10])
}

/// Deterministic colon-free ID used when migrating legacy single-pair / `pairs` configs.
#[must_use]
pub fn legacy_grid_strategy_id(symbol: &str, direction: crate::types::GridDirection) -> String {
    let dir = match direction {
        crate::types::GridDirection::Long => "long",
        crate::types::GridDirection::Short => "short",
    };
    format!("grid_{}_{}", symbol.trim().to_ascii_lowercase(), dir)
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AppConfig {
    pub exchange: ExchangeConfig,
    #[serde(default)]
    pub grid: GridConfig,
    /// Polymorphic strategy parameters for the resolved engine instance (defaults to `grid` when None).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<StrategyConfig>,
    /// Stable strategy identity when resolved for a single engine instance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_id: Option<String>,
    /// Optional user-defined label for this strategy instance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_name: Option<String>,
    /// Multi-strategy instances (preferred over legacy `pairs`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub strategies: Vec<StrategyInstanceConfig>,
    /// Empty preserves the legacy single-pair configuration.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pairs: Vec<TradingPairConfig>,
    pub server: ServerConfig,
    #[serde(default)]
    pub telegram: TelegramConfig,
    #[serde(default)]
    pub ntfy: NtfyConfig,
    #[serde(default)]
    pub global_max_position_notional: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paper_initial_balance: Option<Decimal>,
    #[serde(default)]
    pub pause_on_zero_available_margin: bool,
    /// Pause all strategies when available balance falls to this percentage of margin balance.
    #[serde(default)]
    pub min_available_margin_pct: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradingPairConfig {
    pub symbol: String,
    /// Omitted grids inherit the saved global defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid: Option<GridConfig>,
    #[serde(default)]
    pub exchange: PairExchangeConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telegram: Option<TelegramConfig>,
}

mod internal {
    use super::{redact_optional_secret, redact_secret, AppConfig, NtfyConfig, TelegramConfig};
    use rust_decimal::Decimal;
    use serde::{Deserialize, Serialize};

    /// Legacy per-pair connection fields, read only to migrate older configurations.
    #[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
    pub struct PairExchangeConfig {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub(crate) api_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub(crate) api_secret: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub(crate) recv_window: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub(crate) sync_interval_secs: Option<u64>,
    }

    impl std::fmt::Debug for PairExchangeConfig {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let Self {
                api_key,
                api_secret,
                recv_window,
                sync_interval_secs,
            } = self;
            f.debug_struct("PairExchangeConfig")
                .field("api_key", &redact_optional_secret(api_key))
                .field("api_secret", &redact_optional_secret(api_secret))
                .field("recv_window", recv_window)
                .field("sync_interval_secs", sync_interval_secs)
                .finish()
        }
    }

    /// Shared connection and notification settings, without a pair's symbol or mode.
    #[derive(Clone, PartialEq, Serialize)]
    pub struct GlobalConfig {
        pub(crate) api_key: String,
        pub(crate) api_secret: String,
        pub(crate) recv_window: u64,
        pub(crate) sync_interval_secs: u64,
        pub(crate) telegram: TelegramConfig,
        pub(crate) ntfy: NtfyConfig,
        pub(crate) paper_initial_balance: Option<Decimal>,
        pub(crate) global_max_position_notional: Option<Decimal>,
        pub(crate) pause_on_zero_available_margin: bool,
        pub(crate) min_available_margin_pct: Option<Decimal>,
    }

    impl GlobalConfig {
        pub(crate) fn from_app(config: &AppConfig) -> Self {
            Self {
                api_key: config.exchange.api_key.clone(),
                api_secret: config.exchange.api_secret.clone(),
                recv_window: config.exchange.recv_window,
                sync_interval_secs: config.exchange.sync_interval_secs,
                telegram: config.telegram.clone(),
                ntfy: config.ntfy.clone(),
                paper_initial_balance: config.paper_initial_balance,
                global_max_position_notional: config.global_max_position_notional,
                pause_on_zero_available_margin: config.pause_on_zero_available_margin,
                min_available_margin_pct: config.min_available_margin_pct,
            }
        }

        #[must_use]
        #[inline]
        pub(crate) fn effective_paper_initial_balance(&self) -> Decimal {
            self.paper_initial_balance
                .unwrap_or(crate::types::PAPER_INITIAL_BALANCE)
        }

        pub(crate) fn apply_to(&self, config: &mut AppConfig) {
            config.exchange.api_key = self.api_key.clone();
            config.exchange.api_secret = self.api_secret.clone();
            config.exchange.recv_window = self.recv_window;
            config.exchange.sync_interval_secs = self.sync_interval_secs;
            config.telegram = self.telegram.clone();
            config.ntfy = self.ntfy.clone();
            config.paper_initial_balance = self.paper_initial_balance;
            config.global_max_position_notional = self.global_max_position_notional;
            config.pause_on_zero_available_margin = self.pause_on_zero_available_margin;
            config.min_available_margin_pct = self.min_available_margin_pct;
        }
    }

    impl std::fmt::Debug for GlobalConfig {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let Self {
                api_key,
                api_secret,
                recv_window,
                sync_interval_secs,
                telegram,
                ntfy,
                paper_initial_balance,
                global_max_position_notional,
                pause_on_zero_available_margin,
                min_available_margin_pct,
            } = self;
            f.debug_struct("GlobalConfig")
                .field("api_key", &redact_secret(api_key))
                .field("api_secret", &redact_secret(api_secret))
                .field("recv_window", recv_window)
                .field("sync_interval_secs", sync_interval_secs)
                .field("telegram", telegram)
                .field("ntfy", ntfy)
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
}

pub(crate) use internal::{GlobalConfig, PairExchangeConfig};
impl TradingPairConfig {
    pub fn new(symbol: String) -> Self {
        Self {
            symbol,
            grid: None,
            exchange: PairExchangeConfig::default(),
            telegram: None,
        }
    }

    pub(crate) fn update_from(&mut self, config: &AppConfig) {
        self.grid = Some(config.grid);
        self.exchange = PairExchangeConfig::default();
        self.telegram = None;
    }
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TelegramConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub bot_token: String,
    #[serde(default)]
    pub chat_id: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct NtfyConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ntfy_server_url")]
    pub server_url: String,
    #[serde(default)]
    pub topic: String,
    #[serde(default)]
    pub token: String,
}

impl NtfyConfig {
    #[must_use]
    #[inline]
    pub fn effective_server_url(&self) -> &str {
        let trimmed = self.server_url.trim();
        if trimmed.is_empty() {
            DEFAULT_NTFY_SERVER_URL
        } else {
            trimmed
        }
    }
}

impl Default for NtfyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            server_url: default_ntfy_server_url(),
            topic: String::new(),
            token: String::new(),
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ExchangeConfig {
    #[serde(default = "default_symbol")]
    pub symbol: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub api_secret: String,
    #[serde(default = "default_recv_window")]
    pub recv_window: u64,
    #[serde(default = "default_sync_interval")]
    pub sync_interval_secs: u64,
}

#[must_use]
#[inline]
pub(crate) fn redact_secret(value: &str) -> &'static str {
    if value.is_empty() {
        ""
    } else {
        "[REDACTED]"
    }
}

#[must_use]
#[inline]
pub(crate) fn redact_optional_secret(value: &Option<String>) -> Option<&'static str> {
    value.as_deref().map(redact_secret)
}

impl std::fmt::Debug for TelegramConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            enabled,
            bot_token,
            chat_id,
        } = self;
        f.debug_struct("TelegramConfig")
            .field("enabled", enabled)
            .field("bot_token", &redact_secret(bot_token))
            .field("chat_id", chat_id)
            .finish()
    }
}

impl std::fmt::Debug for NtfyConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            enabled,
            server_url,
            topic,
            token,
        } = self;
        f.debug_struct("NtfyConfig")
            .field("enabled", enabled)
            .field("server_url", server_url)
            .field("topic", &redact_secret(topic))
            .field("token", &redact_secret(token))
            .finish()
    }
}

impl std::fmt::Debug for ExchangeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            symbol,
            api_key,
            api_secret,
            recv_window,
            sync_interval_secs,
        } = self;
        f.debug_struct("ExchangeConfig")
            .field("symbol", symbol)
            .field("api_key", &redact_secret(api_key))
            .field("api_secret", &redact_secret(api_secret))
            .field("recv_window", recv_window)
            .field("sync_interval_secs", sync_interval_secs)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GridConfig {
    /// Long buys to open; short sells to open. Exits are always reduce-only.
    #[serde(default)]
    pub direction: crate::types::GridDirection,
    /// Grid spacing / interval (e.g. 0.1 USDC)
    #[serde(default = "default_grid_interval")]
    pub grid_interval: Decimal,
    /// Order notional amount per grid (e.g. 100 USDC)
    #[serde(default = "default_order_amount")]
    pub order_amount_usdc: Decimal,
    /// Number of pre-placed buy orders below current price
    #[serde(default = "default_window_size")]
    pub buy_window: usize,
    /// Number of pre-placed sell orders above current price
    #[serde(default = "default_window_size")]
    pub sell_window: usize,
    /// Always place Maker orders (Post-Only, timeInForce=GTX)
    #[serde(default = "default_true")]
    pub post_only: bool,
    /// Minimum price limit for grid execution
    pub min_price: Option<Decimal>,
    /// Maximum price limit for grid execution
    pub max_price: Option<Decimal>,
    /// Maximum position limit in USDC value
    pub max_position_usdc: Option<Decimal>,
    /// Pause and cancel managed orders at the limit or before an opening order would exceed it.
    #[serde(default)]
    pub pause_on_max_position: bool,
    /// At the limit, cancel only opening-side orders and keep the strategy running so
    /// reduce-only exits stay on the book. Mutually exclusive with `pause_on_max_position`.
    #[serde(default)]
    pub cancel_opening_on_max_position: bool,
    /// Stop opening (cancel opening-side orders, keep exits) while the mark price is within
    /// this percentage of the position's liquidation price. Inactive without a position or
    /// a reported liquidation price.
    #[serde(default)]
    pub min_liquidation_distance_pct: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GridConfigSummary {
    pub symbol: String,
    pub direction: crate::types::GridDirection,
    pub grid_interval: Decimal,
    pub order_amount_usdc: Decimal,
    pub buy_window: usize,
    pub sell_window: usize,
    pub post_only: bool,
    pub min_price: Option<Decimal>,
    pub max_price: Option<Decimal>,
    pub max_position_usdc: Option<Decimal>,
    pub pause_on_max_position: bool,
    pub cancel_opening_on_max_position: bool,
    pub min_liquidation_distance_pct: Option<Decimal>,
}

fn default_symbol() -> String {
    "SOLUSDC".to_string()
}

fn default_recv_window() -> u64 {
    5000
}

fn default_sync_interval() -> u64 {
    3
}

fn default_true() -> bool {
    true
}

fn default_grid_interval() -> Decimal {
    dec!(0.1)
}

fn default_order_amount() -> Decimal {
    dec!(100.0)
}

fn default_window_size() -> usize {
    5
}

fn default_host() -> String {
    "127.0.0.1".to_string()
}

fn default_port() -> u16 {
    8080
}

fn default_ntfy_server_url() -> String {
    DEFAULT_NTFY_SERVER_URL.to_string()
}

impl Default for ExchangeConfig {
    fn default() -> Self {
        Self {
            symbol: default_symbol(),
            api_key: String::new(),
            api_secret: String::new(),
            recv_window: default_recv_window(),
            sync_interval_secs: default_sync_interval(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
        }
    }
}

impl Default for GridConfig {
    fn default() -> Self {
        Self {
            direction: crate::types::GridDirection::Long,
            grid_interval: default_grid_interval(),
            order_amount_usdc: default_order_amount(),
            buy_window: default_window_size(),
            sell_window: default_window_size(),
            post_only: default_true(),
            min_price: None,
            max_price: None,
            max_position_usdc: Some(dec!(2000.0)),
            pause_on_max_position: false,
            cancel_opening_on_max_position: false,
            min_liquidation_distance_pct: None,
        }
    }
}

impl AppConfig {
    #[must_use]
    pub fn resolved_strategy_config(&self) -> StrategyConfig {
        self.strategy
            .clone()
            .unwrap_or(StrategyConfig::Grid(self.grid))
    }

    #[must_use]
    pub fn resolved_strategy_id(&self) -> String {
        self.strategy_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| match self.strategy.as_ref() {
                Some(StrategyConfig::Martingale(m)) => {
                    let dir = match m.direction {
                        crate::types::GridDirection::Long => "long",
                        crate::types::GridDirection::Short => "short",
                    };
                    format!(
                        "martingale_{}_{}",
                        self.exchange.symbol.trim().to_ascii_lowercase(),
                        dir
                    )
                }
                Some(StrategyConfig::Trend(t)) => {
                    let dir = t.direction.as_str().to_ascii_lowercase();
                    format!(
                        "trend_{}_{}",
                        self.exchange.symbol.trim().to_ascii_lowercase(),
                        dir
                    )
                }
                _ => legacy_grid_strategy_id(&self.exchange.symbol, self.grid.direction),
            })
    }

    #[must_use]
    #[inline]
    pub fn strategy_type(&self) -> StrategyType {
        self.strategy
            .as_ref()
            .map_or(StrategyType::Grid, StrategyConfig::strategy_type)
    }

    #[must_use]
    #[inline]
    pub fn leg_scope(&self) -> PositionLegScope {
        match self.strategy.as_ref() {
            Some(strategy) => strategy.leg_scope(),
            None => PositionLegScope::from(self.grid.direction),
        }
    }

    #[must_use]
    #[inline]
    pub fn martingale_config(&self) -> Option<&MartingaleConfig> {
        self.strategy
            .as_ref()
            .and_then(StrategyConfig::as_martingale)
    }

    #[must_use]
    #[inline]
    pub fn trend_config(&self) -> Option<&TrendConfig> {
        self.strategy.as_ref().and_then(StrategyConfig::as_trend)
    }

    /// Normalize pair/strategy settings and promote legacy connection/notification overrides to globals.
    pub fn ensure_pair_list(&mut self) -> anyhow::Result<()> {
        // Previous versions stored globals in each pair and cleared the shared copy.
        // The first pair supplies the migration baseline; subsequent saves remove overrides.
        if let Some(first) = self.pairs.first() {
            if let Some(value) = &first.exchange.api_key {
                self.exchange.api_key = value.clone();
            }
            if let Some(value) = &first.exchange.api_secret {
                self.exchange.api_secret = value.clone();
            }
            if let Some(value) = first.exchange.recv_window {
                self.exchange.recv_window = value;
            }
            if let Some(value) = first.exchange.sync_interval_secs {
                self.exchange.sync_interval_secs = value;
            }
            if let Some(value) = &first.telegram {
                self.telegram = value.clone();
            }
        }
        let resolved = self.strategy_configs()?;
        self.strategies = resolved
            .iter()
            .map(|config| {
                StrategyInstanceConfig::new(
                    config.resolved_strategy_id(),
                    config.exchange.symbol.clone(),
                    config.strategy_name.clone(),
                    config.resolved_strategy_config(),
                )
            })
            .collect();
        let mut seen_pair_symbols = std::collections::HashSet::new();
        self.pairs = resolved
            .iter()
            .filter(|config| {
                config.strategy_type() == StrategyType::Grid
                    && seen_pair_symbols.insert(config.exchange.symbol.clone())
            })
            .map(|config| {
                let mut pair = TradingPairConfig::new(config.exchange.symbol.clone());
                pair.update_from(config);
                pair
            })
            .collect();
        if let Some(first) = self.strategies.first() {
            self.exchange.symbol = first.symbol.clone();
        }
        Ok(())
    }

    #[must_use]
    pub(crate) fn summary(&self) -> GridConfigSummary {
        if let Some(m) = self.martingale_config() {
            return GridConfigSummary {
                symbol: self.exchange.symbol.clone(),
                direction: m.direction,
                grid_interval: Decimal::ZERO,
                order_amount_usdc: m.base_order_usdc,
                buy_window: 0,
                sell_window: 0,
                post_only: m.post_only_safety,
                min_price: None,
                max_price: None,
                max_position_usdc: m.max_position_usdc,
                pause_on_max_position: false,
                cancel_opening_on_max_position: false,
                min_liquidation_distance_pct: m.min_liquidation_distance_pct,
            };
        }
        if let Some(t) = self.trend_config() {
            let order_usdc = match &t.sizing {
                TrendSizingMode::FixedNotional { order_usdc } => *order_usdc,
                TrendSizingMode::FixedRiskAtr { risk_usdc, .. } => *risk_usdc,
            };
            return GridConfigSummary {
                symbol: self.exchange.symbol.clone(),
                direction: t.direction.default_grid_direction(),
                grid_interval: Decimal::ZERO,
                order_amount_usdc: order_usdc,
                buy_window: 0,
                sell_window: 0,
                post_only: false,
                min_price: None,
                max_price: None,
                max_position_usdc: t.max_position_usdc,
                pause_on_max_position: false,
                cancel_opening_on_max_position: false,
                min_liquidation_distance_pct: t.min_liquidation_distance_pct,
            };
        }
        GridConfigSummary {
            symbol: self.exchange.symbol.clone(),
            direction: self.grid.direction,
            grid_interval: self.grid.grid_interval,
            order_amount_usdc: self.grid.order_amount_usdc,
            buy_window: self.grid.buy_window,
            sell_window: self.grid.sell_window,
            post_only: self.grid.post_only,
            min_price: self.grid.min_price,
            max_price: self.grid.max_price,
            max_position_usdc: self.grid.max_position_usdc,
            pause_on_max_position: self.grid.pause_on_max_position,
            cancel_opening_on_max_position: self.grid.cancel_opening_on_max_position,
            min_liquidation_distance_pct: self.grid.min_liquidation_distance_pct,
        }
    }
}

impl ExchangeConfig {
    /// Paper mode is the absence of API credentials; configured credentials run live.
    #[must_use]
    #[inline]
    pub fn trading_mode(&self) -> crate::types::TradingMode {
        if self.api_key.trim().is_empty() && self.api_secret.trim().is_empty() {
            crate::types::TradingMode::Paper
        } else {
            crate::types::TradingMode::Live
        }
    }

    #[must_use]
    #[inline]
    pub(crate) fn is_paper(&self) -> bool {
        self.trading_mode() == crate::types::TradingMode::Paper
    }

    #[must_use]
    pub fn account_scope(&self) -> String {
        use hmac::{Hmac, Mac};
        static KEY: std::sync::LazyLock<[u8; 32]> = std::sync::LazyLock::new(|| {
            let mut key = [0u8; 32];
            rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut key);
            key
        });
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(KEY.as_slice())
            .expect("HMAC-SHA256 accepts a 32-byte key");
        mac.update(self.trading_mode().as_str().as_bytes());
        mac.update(&[0u8]);
        mac.update(self.api_key.trim().as_bytes());
        mac.update(&[0u8]);
        mac.update(self.api_secret.trim().as_bytes());
        let bytes = mac.finalize().into_bytes();
        hex::encode(&bytes[..8])
    }
}

impl AppConfig {
    #[must_use]
    #[inline]
    pub(crate) fn effective_paper_initial_balance(&self) -> Decimal {
        self.paper_initial_balance
            .unwrap_or(crate::types::PAPER_INITIAL_BALANCE)
    }
}

mod config_validation;
pub(crate) use config_validation::{
    check_leg_conflict_against, validate_global_position_limit, validate_min_available_margin_pct,
    validate_paper_initial_balance, MAX_SYNC_INTERVAL_SECS,
};
pub use config_validation::{validate_strategy_id, validate_symbol};

#[cfg(test)]
mod tests;
