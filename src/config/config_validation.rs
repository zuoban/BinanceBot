use super::{
    validate_strategy_id as check_strategy_id, AppConfig, ExchangeConfig, GridConfig, NtfyConfig,
    ServerConfig, TelegramConfig,
};
use anyhow::Context;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

const MAX_CONFIG_NOTIONAL_OR_PRICE: Decimal = dec!(1_000_000_000_000);
pub(crate) const MAX_SYNC_INTERVAL_SECS: u64 = 300;

pub(crate) fn check_leg_conflict_against(
    existing: &[super::StrategyInstanceConfig],
    ignore_id: Option<&str>,
    symbol: &str,
    leg: super::PositionLegScope,
) -> anyhow::Result<()> {
    for other in existing {
        if ignore_id.is_some_and(|id| other.id == id) || !other.symbol.eq_ignore_ascii_case(symbol)
        {
            continue;
        }
        if other.strategy.leg_scope().conflicts_with(leg) {
            let label = super::normalized_strategy_name(other.name.clone())
                .unwrap_or_else(|| other.id.clone());
            anyhow::bail!(
                "{} 的 {} 仓位腿已被策略「{}」占用，请选用其他方向或创建其他交易对",
                symbol,
                leg.label_zh(),
                label
            );
        }
    }
    Ok(())
}

impl AppConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_paper_initial_balance(self.paper_initial_balance)?;
        validate_global_position_limit(self.global_max_position_notional)?;
        validate_min_available_margin_pct(self.min_available_margin_pct)?;
        if !self.strategies.is_empty() || !self.pairs.is_empty() {
            for config in self.strategy_configs()? {
                config.validate().with_context(|| {
                    format!(
                        "策略 {} ({}) 配置无效",
                        config.resolved_strategy_id(),
                        config.exchange.symbol
                    )
                })?;
            }
            return Ok(());
        }
        if let Some(id) = self.strategy_id.as_deref() {
            check_strategy_id(id)?;
        }
        validate_symbol(&self.exchange.symbol)?;
        self.resolved_strategy_config().validate()?;
        self.exchange.validate()?;
        self.telegram.validate()?;
        self.ntfy.validate()?;
        Ok(())
    }

    /// Resolve independent engine configs; the global symbol is ignored when strategies/pairs are explicit.
    pub fn strategy_configs(&self) -> anyhow::Result<Vec<Self>> {
        if !self.strategies.is_empty() {
            let mut ids = std::collections::HashSet::new();
            let mut configs = Vec::with_capacity(self.strategies.len());
            for (idx, entry) in self.strategies.iter().enumerate() {
                check_strategy_id(&entry.id)?;
                anyhow::ensure!(ids.insert(&entry.id), "重复配置策略 ID: {}", entry.id);
                validate_symbol(&entry.symbol)?;
                check_leg_conflict_against(
                    &self.strategies[..idx],
                    None,
                    &entry.symbol,
                    entry.strategy.leg_scope(),
                )?;
                let mut config = self.clone();
                config.strategies.clear();
                config.pairs.clear();
                config.strategy_id = Some(entry.id.clone());
                config.strategy_name = super::normalized_strategy_name(entry.name.clone());
                config.exchange.symbol = entry.symbol.clone();
                config.strategy = Some(entry.strategy.clone());
                match &entry.strategy {
                    super::StrategyConfig::Grid(grid) => config.grid = *grid,
                    super::StrategyConfig::Martingale(m) => {
                        config.grid.direction = m.direction;
                    }
                    super::StrategyConfig::Trend(t) => {
                        config.grid.direction = t.direction.default_grid_direction();
                    }
                }
                configs.push(config);
            }
            return Ok(configs);
        }
        if self.pairs.is_empty() {
            let mut single = self.clone();
            if single.strategy_id.is_none() {
                single.strategy_id = Some(single.resolved_strategy_id());
            }
            single.strategy_name = super::normalized_strategy_name(single.strategy_name.take());
            return Ok(vec![single]);
        }
        let mut symbols = std::collections::HashSet::new();
        let mut configs = Vec::with_capacity(self.pairs.len());
        for pair in &self.pairs {
            validate_symbol(&pair.symbol)?;
            anyhow::ensure!(
                symbols.insert(&pair.symbol),
                "重复配置交易对: {}",
                pair.symbol
            );
            let mut config = self.clone();
            config.strategies.clear();
            config.pairs.clear();
            config.exchange.symbol = pair.symbol.clone();
            config.grid = pair.grid.unwrap_or(self.grid);
            config.strategy_id = Some(super::legacy_grid_strategy_id(
                &pair.symbol,
                config.grid.direction,
            ));
            config.strategy_name = None;
            configs.push(config);
        }
        Ok(configs)
    }
}

impl GridConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.grid_interval > Decimal::ZERO, "网格间距必须大于 0");
        anyhow::ensure!(
            self.grid_interval <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "网格间距超出允许上限"
        );
        anyhow::ensure!(self.order_amount_usdc > Decimal::ZERO, "每格金额必须大于 0");
        anyhow::ensure!(
            self.order_amount_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "每格金额超出允许上限"
        );
        anyhow::ensure!(self.post_only, "滑动网格策略必须开启 Post-Only Maker 挂单");
        anyhow::ensure!(
            (1..=50).contains(&self.buy_window) && (1..=50).contains(&self.sell_window),
            "买入和卖出窗口必须在 1-50 之间"
        );
        if let Some(minimum) = self.min_price {
            anyhow::ensure!(minimum > Decimal::ZERO, "价格下限必须大于 0");
            anyhow::ensure!(
                minimum <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "价格下限超出允许上限"
            );
        }
        if let Some(maximum) = self.max_price {
            anyhow::ensure!(maximum > Decimal::ZERO, "价格上限必须大于 0");
            anyhow::ensure!(
                maximum <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "价格上限超出允许上限"
            );
        }
        if let (Some(minimum), Some(maximum)) = (self.min_price, self.max_price) {
            anyhow::ensure!(minimum < maximum, "价格下限必须小于上限");
        }
        if let Some(limit) = self.max_position_usdc {
            anyhow::ensure!(limit > Decimal::ZERO, "最大持仓金额必须大于 0");
            anyhow::ensure!(
                limit <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "最大持仓金额超出允许上限"
            );
        }
        anyhow::ensure!(
            !self.pause_on_max_position || self.max_position_usdc.is_some(),
            "启用达到上限时暂停策略前，请设置最大持仓名义价值"
        );
        anyhow::ensure!(
            !self.cancel_opening_on_max_position || self.max_position_usdc.is_some(),
            "启用达到上限时撤销开仓单前，请设置最大持仓名义价值"
        );
        anyhow::ensure!(
            !(self.pause_on_max_position && self.cancel_opening_on_max_position),
            "达到上限时暂停策略与仅撤销开仓单不能同时启用"
        );
        if let Some(distance) = self.min_liquidation_distance_pct {
            anyhow::ensure!(
                distance > Decimal::ZERO && distance < dec!(100),
                "强平距离阈值必须大于 0 且小于 100（百分比）"
            );
        }
        Ok(())
    }
}

impl super::MartingaleConfig {
    /// Compute cumulative price deviations `[D_1, ..., D_N]` in percentage points.
    pub fn cumulative_deviations_pct(&self) -> anyhow::Result<Vec<Decimal>> {
        anyhow::ensure!(
            (1..=15).contains(&self.max_safety_orders),
            "最大安全单数量必须在 1-15 之间"
        );
        anyhow::ensure!(
            self.price_deviation_pct > Decimal::ZERO && self.price_deviation_pct < dec!(95),
            "初始安全单偏离百分比必须大于 0 且小于 95"
        );
        anyhow::ensure!(
            self.step_scale >= Decimal::ONE && self.step_scale <= dec!(10),
            "安全单间距乘数必须在 1.0-10.0 之间"
        );
        let mut out = Vec::with_capacity(self.max_safety_orders);
        let mut cumulative = Decimal::ZERO;
        let mut step = self.price_deviation_pct;
        for idx in 0..self.max_safety_orders {
            if idx > 0 {
                step = step
                    .checked_mul(self.step_scale)
                    .ok_or_else(|| anyhow::anyhow!("安全单累计偏离超出数值范围"))?;
            }
            cumulative = cumulative
                .checked_add(step)
                .ok_or_else(|| anyhow::anyhow!("安全单累计偏离超出数值范围"))?;
            anyhow::ensure!(cumulative <= dec!(1000), "安全单累计偏离过大");
            out.push(cumulative);
        }
        Ok(out)
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.base_order_usdc > Decimal::ZERO
                && self.base_order_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "首单名义金额必须大于 0 且不超过允许上限"
        );
        anyhow::ensure!(
            self.safety_order_usdc > Decimal::ZERO
                && self.safety_order_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "基础安全单金额必须大于 0 且不超过允许上限"
        );
        anyhow::ensure!(
            (1..=15).contains(&self.max_safety_orders),
            "最大安全单数量必须在 1-15 之间"
        );
        anyhow::ensure!(
            (1..=self.max_safety_orders).contains(&self.active_safety_window),
            "盘口活跃安全单窗口必须在 1 与最大安全单数量之间"
        );
        anyhow::ensure!(
            self.volume_scale >= Decimal::ONE && self.volume_scale <= dec!(10),
            "安全单倍投乘数必须在 1.0-10.0 之间"
        );
        let mut notional = self.safety_order_usdc;
        for idx in 0..self.max_safety_orders {
            if idx > 0 {
                notional = notional
                    .checked_mul(self.volume_scale)
                    .ok_or_else(|| anyhow::anyhow!("安全单名义金额超出数值范围"))?;
            }
            anyhow::ensure!(
                notional <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "第 {} 档安全单金额超出允许上限",
                idx + 1
            );
        }
        let deviations = self.cumulative_deviations_pct()?;
        let max_dev = *deviations.last().unwrap_or(&Decimal::ZERO);
        if self.direction == crate::types::GridDirection::Long {
            anyhow::ensure!(
                max_dev < dec!(95),
                "做多方向最大安全单累计偏离（{max_dev}%）必须严格小于 95%"
            );
        }
        anyhow::ensure!(
            self.take_profit_pct > Decimal::ZERO && self.take_profit_pct <= dec!(500),
            "止盈百分比必须大于 0 且不超过 500%"
        );
        if let Some(callback) = self.trailing_tp_callback_pct {
            anyhow::ensure!(
                callback > Decimal::ZERO && callback < self.take_profit_pct,
                "追踪止盈回撤百分比必须大于 0 且严格小于止盈百分比"
            );
        }
        if let Some(stop_loss) = self.stop_loss_pct {
            anyhow::ensure!(
                stop_loss > max_dev,
                "硬止损百分比（{stop_loss}%）必须严格大于最后一档安全单累计偏离（{max_dev}%）"
            );
            if self.direction == crate::types::GridDirection::Long {
                anyhow::ensure!(stop_loss < dec!(99), "做多硬止损百分比必须严格小于 99%");
            }
        }
        if let Some(rsi) = &self.entry_rsi {
            anyhow::ensure!(
                crate::types::kline_interval_duration_ms(&rsi.interval).is_some(),
                "不支持的 RSI K 线周期：{}",
                rsi.interval
            );
            anyhow::ensure!((2..=100).contains(&rsi.period), "RSI 周期必须在 2-100 之间");
            anyhow::ensure!(
                rsi.threshold >= Decimal::ONE && rsi.threshold <= dec!(99),
                "RSI 入场阈值必须在 1-99 之间"
            );
        }
        if let Some(ema) = &self.trend_ema_filter {
            anyhow::ensure!(
                crate::types::kline_interval_duration_ms(&ema.interval).is_some(),
                "不支持的趋势 EMA K 线周期：{}",
                ema.interval
            );
            anyhow::ensure!(
                (5..=500).contains(&ema.period),
                "趋势 EMA 周期必须在 5-500 之间"
            );
        }
        anyhow::ensure!(
            self.stop_loss_cooldown_bars <= 200,
            "止损冷却 K 线根数必须在 0-200 之间"
        );
        if let Some(limit) = self.max_position_usdc {
            anyhow::ensure!(
                limit > Decimal::ZERO && limit <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "最大持仓金额必须大于 0 且不超过允许上限"
            );
        }
        if let Some(distance) = self.min_liquidation_distance_pct {
            anyhow::ensure!(
                distance > Decimal::ZERO && distance < dec!(100),
                "强平距离阈值必须大于 0 且小于 100（百分比）"
            );
        }
        Ok(())
    }
}

impl super::TrendConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            crate::types::kline_interval_duration_ms(&self.kline_interval).is_some(),
            "CTA 趋势策略 K 线周期不受支持：{}",
            self.kline_interval
        );
        anyhow::ensure!(
            (2..=200).contains(&self.atr_period),
            "CTA ATR 周期必须在 2-200 之间"
        );
        match &self.template {
            super::TrendTemplateConfig::Donchian {
                entry_period,
                exit_period,
                filter_ema_period,
            } => {
                anyhow::ensure!(
                    (2..=500).contains(entry_period),
                    "唐奇安入场突破周期必须在 2-500 之间"
                );
                anyhow::ensure!(
                    (1..=*entry_period).contains(exit_period),
                    "唐奇安出场周期必须在 1 与入场周期之间"
                );
                if let Some(ema_p) = filter_ema_period {
                    anyhow::ensure!(
                        (5..=500).contains(ema_p),
                        "唐奇安过滤 EMA 周期必须在 5-500 之间"
                    );
                }
            }
            super::TrendTemplateConfig::DualEma {
                fast_period,
                slow_period,
                min_spread_pct,
                cooldown_bars,
            } => {
                anyhow::ensure!(
                    (2..=200).contains(fast_period),
                    "双 EMA 快线周期必须在 2-200 之间"
                );
                anyhow::ensure!(
                    *slow_period > *fast_period && *slow_period <= 500,
                    "双 EMA 慢线周期必须严格大于快线周期且不超过 500"
                );
                anyhow::ensure!(
                    *min_spread_pct >= Decimal::ZERO && *min_spread_pct <= dec!(10),
                    "双 EMA 最小偏离过滤须在 0-10% 之间"
                );
                anyhow::ensure!(*cooldown_bars <= 100, "双 EMA 冷却 K 线数不能超过 100");
            }
            super::TrendTemplateConfig::Supertrend {
                atr_period,
                multiplier,
                ..
            } => {
                anyhow::ensure!(
                    (2..=200).contains(atr_period),
                    "Supertrend ATR 周期必须在 2-200 之间"
                );
                anyhow::ensure!(
                    *multiplier >= dec!(0.5) && *multiplier <= dec!(20),
                    "Supertrend 倍数必须在 0.5-20.0 之间"
                );
            }
        }
        match &self.sizing {
            super::TrendSizingMode::FixedNotional { order_usdc } => {
                anyhow::ensure!(
                    *order_usdc > Decimal::ZERO && *order_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                    "固定开仓名义金额必须大于 0 且不超过允许上限"
                );
            }
            super::TrendSizingMode::FixedRiskAtr {
                risk_usdc,
                atr_period,
                stop_atr_mult,
                max_position_usdc,
            } => {
                anyhow::ensure!(
                    *risk_usdc > Decimal::ZERO && *risk_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                    "单笔固定风险金额必须大于 0 且不超过允许上限"
                );
                anyhow::ensure!(
                    (2..=200).contains(atr_period),
                    "风险定仓 ATR 周期必须在 2-200 之间"
                );
                anyhow::ensure!(
                    *stop_atr_mult > Decimal::ZERO && *stop_atr_mult <= dec!(20),
                    "风险定仓止损 ATR 倍数必须在 (0, 20] 之间"
                );
                anyhow::ensure!(
                    *max_position_usdc > Decimal::ZERO
                        && *max_position_usdc <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                    "风险定仓最大名义金额上限必须大于 0 且不超过允许上限"
                );
            }
        }
        if let Some(mult) = self.stop_atr_mult {
            anyhow::ensure!(
                mult > Decimal::ZERO && mult <= dec!(20),
                "初始 ATR 止损倍数必须在 (0, 20] 之间"
            );
        }
        if let Some(act) = self.trailing_activation_pct {
            anyhow::ensure!(
                act > Decimal::ZERO && act <= dec!(200),
                "移动止盈激活涨幅必须在 (0, 200]% 之间"
            );
        }
        if let Some(cb) = self.trailing_callback_pct {
            anyhow::ensure!(
                cb > Decimal::ZERO && cb < dec!(50),
                "移动止盈回撤比例必须在 (0, 50)% 之间"
            );
        }
        if let Some(atr_mult) = self.trailing_atr_mult {
            anyhow::ensure!(
                atr_mult > Decimal::ZERO && atr_mult <= dec!(20),
                "移动止盈 ATR 倍数必须在 (0, 20] 之间"
            );
        }
        anyhow::ensure!(
            self.sl_update_debounce_pct > Decimal::ZERO && self.sl_update_debounce_pct <= dec!(10),
            "止损单改价防抖阈值必须在 (0, 10]% 之间"
        );
        if let Some(limit) = self.max_position_usdc {
            anyhow::ensure!(
                limit > Decimal::ZERO && limit <= MAX_CONFIG_NOTIONAL_OR_PRICE,
                "CTA 最大持仓名义价值必须大于 0 且不超过允许上限"
            );
        }
        if let Some(distance) = self.min_liquidation_distance_pct {
            anyhow::ensure!(
                distance > Decimal::ZERO && distance < dec!(100),
                "强平距离阈值必须大于 0 且小于 100（百分比）"
            );
        }
        if let Some(adx) = &self.adx_filter {
            anyhow::ensure!((2..=100).contains(&adx.period), "ADX 周期必须在 2-100 之间");
            anyhow::ensure!(
                adx.min_adx >= Decimal::ZERO && adx.min_adx <= dec!(100),
                "ADX 最小趋势强度阈值必须在 0-100 之间"
            );
        }
        Ok(())
    }
}

impl ServerConfig {
    pub fn socket_addr(&self) -> anyhow::Result<std::net::SocketAddr> {
        anyhow::ensure!(self.port > 0, "监听端口必须在 1-65535 之间");
        let trimmed = self.host.trim();
        let raw = trimmed
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(trimmed);
        let host = raw
            .parse::<std::net::IpAddr>()
            .context("监听地址必须是有效的 IPv4 或 IPv6 地址")?;
        Ok(std::net::SocketAddr::new(host, self.port))
    }
}

impl ExchangeConfig {
    pub fn validate_api_key(api_key: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !api_key.is_empty()
                && api_key.trim() == api_key
                && api_key.len() <= 256
                && api_key.chars().all(|ch| ch.is_ascii_graphic())
                && reqwest::header::HeaderValue::from_str(api_key).is_ok(),
            "API Key 格式无效（仅允许可见 ASCII 字符，不能包含空白或控制字符）"
        );
        Ok(())
    }

    pub fn validate_api_secret(api_secret: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !api_secret.is_empty()
                && api_secret.trim() == api_secret
                && api_secret.len() <= 256
                && api_secret.chars().all(|ch| ch.is_ascii_graphic()),
            "API Secret 格式无效"
        );
        Ok(())
    }

    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=MAX_SYNC_INTERVAL_SECS).contains(&self.sync_interval_secs),
            "同步间隔必须在 1-{MAX_SYNC_INTERVAL_SECS} 秒之间"
        );
        anyhow::ensure!(
            (1..=60_000).contains(&self.recv_window),
            "请求有效窗口必须在 1-60000 毫秒之间"
        );
        if !self.api_key.is_empty() || !self.api_secret.is_empty() {
            anyhow::ensure!(
                !self.api_key.trim().is_empty() && !self.api_secret.trim().is_empty(),
                "API Key 和 Secret 必须同时配置：配置后以实盘运行，全部清空后以模拟盘运行"
            );
            Self::validate_api_key(&self.api_key)?;
            Self::validate_api_secret(&self.api_secret)?;
        }
        Ok(())
    }
}

impl TelegramConfig {
    pub fn validate_bot_token(token: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !token.is_empty()
                && token.trim() == token
                && token.len() <= 256
                && token.chars().all(|ch| {
                    ch.is_ascii_graphic() && !matches!(ch, '/' | '?' | '#' | '\\' | '%' | '@')
                }),
            "Telegram Bot Token 格式无效"
        );
        Ok(())
    }

    pub fn validate_chat_id(chat_id: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !chat_id.is_empty()
                && chat_id.trim() == chat_id
                && chat_id.len() <= 128
                && !chat_id.chars().any(|ch| ch.is_control()),
            "Telegram Chat ID 格式无效"
        );
        Ok(())
    }

    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.enabled || (!self.bot_token.trim().is_empty() && !self.chat_id.trim().is_empty()),
            "启用 Telegram 通知前请填写 Bot Token 和 Chat ID"
        );
        if self.enabled || !self.bot_token.is_empty() {
            Self::validate_bot_token(&self.bot_token)?;
        }
        if self.enabled || !self.chat_id.is_empty() {
            Self::validate_chat_id(&self.chat_id)?;
        }
        Ok(())
    }
}

impl NtfyConfig {
    pub fn validate_server_url(raw: &str) -> anyhow::Result<()> {
        let parsed = url::Url::parse(raw).ok();
        let valid = !raw.is_empty()
            && raw.trim() == raw
            && raw.len() <= 256
            && !raw.contains('?')
            && !raw.contains('#')
            && !raw.chars().any(char::is_control)
            && parsed.as_ref().is_some_and(|parsed| {
                matches!(parsed.scheme(), "http" | "https")
                    && parsed.host_str().is_some_and(|host| !host.is_empty())
                    && parsed.username().is_empty()
                    && parsed.password().is_none()
                    && parsed.path() == "/"
                    && parsed.query().is_none()
                    && parsed.fragment().is_none()
            });
        anyhow::ensure!(
            valid,
            "ntfy 服务地址格式无效（请填写 http:// 或 https:// 根地址，不含路径或查询参数）"
        );
        if let Some(host) = parsed.as_ref().and_then(|u| u.host_str()) {
            let lower = host.to_ascii_lowercase();
            let is_metadata = lower == "169.254.169.254"
                || lower == "metadata.google.internal"
                || lower == "metadata.goog"
                || lower == "fd00:ec2::254";
            anyhow::ensure!(!is_metadata, "ntfy 服务地址不允许指向云元数据地址");
        }
        Ok(())
    }

    pub fn validate_topic(topic: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !topic.is_empty()
                && topic.trim() == topic
                && topic.len() <= 64
                && topic
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_')),
            "ntfy Topic 格式无效（仅允许 1-64 位字母、数字、下划线或连字符）"
        );
        Ok(())
    }

    pub fn validate_token(token: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            !token.is_empty()
                && token.trim() == token
                && token.len() <= 256
                && token.chars().all(|ch| ch.is_ascii_graphic())
                && reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")).is_ok(),
            "ntfy 访问令牌格式无效"
        );
        Ok(())
    }

    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.enabled || !self.topic.trim().is_empty(),
            "启用 ntfy 通知前请填写 Topic"
        );
        if !self.server_url.is_empty() {
            Self::validate_server_url(&self.server_url)?;
        } else if self.enabled {
            Self::validate_server_url(self.effective_server_url())?;
        }
        if self.enabled || !self.topic.is_empty() {
            Self::validate_topic(&self.topic)?;
        }
        if !self.token.is_empty() {
            Self::validate_token(&self.token)?;
            let effective = self.effective_server_url();
            if let Ok(parsed) = url::Url::parse(effective) {
                if parsed.scheme() == "http" {
                    let is_loopback = parsed.host_str().is_some_and(|h| {
                        h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "[::1]"
                    });
                    anyhow::ensure!(
                        is_loopback,
                        "携带 ntfy 访问令牌时必须使用 https:// 地址（本地回环调试除外）"
                    );
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_paper_initial_balance(balance: Option<Decimal>) -> anyhow::Result<()> {
    if let Some(balance) = balance {
        anyhow::ensure!(balance > Decimal::ZERO, "模拟盘初始资金必须大于 0");
        anyhow::ensure!(
            balance <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "模拟盘初始资金超出允许上限"
        );
    }
    Ok(())
}

pub(crate) fn validate_global_position_limit(limit: Option<Decimal>) -> anyhow::Result<()> {
    if let Some(limit) = limit {
        anyhow::ensure!(limit > Decimal::ZERO, "全局最大持仓金额必须大于 0");
        anyhow::ensure!(
            limit <= MAX_CONFIG_NOTIONAL_OR_PRICE,
            "全局最大持仓金额超出允许上限"
        );
    }
    Ok(())
}

pub(crate) fn validate_min_available_margin_pct(pct: Option<Decimal>) -> anyhow::Result<()> {
    if let Some(pct) = pct {
        anyhow::ensure!(
            pct > Decimal::ZERO && pct < dec!(100),
            "可用保证金比例阈值必须大于 0 且小于 100（百分比）"
        );
    }
    Ok(())
}

pub fn validate_strategy_id(id: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !id.is_empty()
            && id.len() <= 64
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "策略 ID 只能包含 1-64 位字母、数字、下划线或连字符: {}",
        id
    );
    Ok(())
}

pub fn validate_symbol(symbol: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        (3..=32).contains(&symbol.len())
            && symbol
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit()),
        "交易对只能包含 3-32 位大写字母和数字: {}",
        symbol
    );
    Ok(())
}
