use super::AppConfig;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[test]
fn server_host_defaults_to_loopback_when_missing() {
    let config: super::ServerConfig = serde_json::from_value(serde_json::json!({})).unwrap();
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 8080);
}

#[test]
fn validation_checks_grid_exchange_and_notification_boundaries() {
    let mut config = AppConfig::default();
    config.grid.buy_window = 1;
    config.grid.sell_window = 50;
    config.exchange.recv_window = 60_000;
    assert!(config.validate().is_ok());
    config.grid.buy_window = 0;
    assert!(config.validate().unwrap_err().to_string().contains("窗口"));
    config.grid.buy_window = 1;
    config.grid.min_price = Some(dec!(10));
    config.grid.max_price = Some(dec!(10));
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("价格下限必须小于上限"));
    config.grid.max_price = Some(dec!(11));
    config.exchange.recv_window = 60_001;
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("请求有效窗口"));
    config.exchange.recv_window = 1;
    config.exchange.api_key = "key".into();
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("API Key"));
    config.exchange.api_key = "key".into();
    config.exchange.api_secret = "secret".into();
    config.telegram.enabled = true;
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("Telegram"));
    config.telegram.bot_token = "token".into();
    config.telegram.chat_id = "chat".into();
    assert!(config.validate().is_ok());
}

#[test]
fn validation_rejects_extreme_decimal_bounds() {
    let limit = dec!(1_000_000_000_000);
    let over = dec!(1_000_000_000_001);

    let mut base = AppConfig::default();
    base.grid.grid_interval = limit;
    base.grid.order_amount_usdc = limit;
    base.grid.min_price = Some(dec!(1));
    base.grid.max_price = Some(limit);
    base.grid.max_position_usdc = Some(limit);
    base.global_max_position_notional = Some(limit);
    assert!(base.validate().is_ok());

    for value in [over, Decimal::MAX] {
        let mut c = AppConfig::default();
        c.grid.grid_interval = value;
        assert!(c.validate().is_err());

        let mut c = AppConfig::default();
        c.grid.order_amount_usdc = value;
        assert!(c.validate().is_err());

        let mut c = AppConfig::default();
        c.grid.min_price = Some(value);
        assert!(c.validate().is_err());

        let mut c = AppConfig::default();
        c.grid.max_price = Some(value);
        assert!(c.validate().is_err());

        let mut c = AppConfig::default();
        c.grid.max_position_usdc = Some(value);
        assert!(c.validate().is_err());

        let c = AppConfig {
            global_max_position_notional: Some(value),
            ..Default::default()
        };
        assert!(c.validate().is_err());
    }
}

#[test]
fn legacy_configs_default_long_and_pairs_keep_independent_directions() {
    use crate::types::GridDirection;
    let mut serialized = serde_json::to_value(AppConfig::default()).unwrap();
    serialized["grid"]
        .as_object_mut()
        .unwrap()
        .remove("direction");
    let mut config: AppConfig = serde_json::from_value(serialized).unwrap();
    assert_eq!(config.grid.direction, GridDirection::Long);
    config.pairs = ["SOLUSDC", "BTCUSDT"]
        .map(|symbol| super::TradingPairConfig::new(symbol.into()))
        .to_vec();
    let mut short = config.grid;
    short.direction = GridDirection::Short;
    config.pairs[1].grid = Some(short);
    let configs = config.strategy_configs().unwrap();
    assert_eq!(configs[0].grid.direction, GridDirection::Long);
    assert_eq!(configs[1].grid.direction, GridDirection::Short);
    config.ensure_pair_list().unwrap();
    assert_eq!(
        config.pairs[1].grid.as_ref().unwrap().direction,
        GridDirection::Short
    );
}

#[test]
fn shared_credentials_stay_global_when_pair_settings_are_saved() {
    let mut config = AppConfig::default();
    config.exchange.api_key = "legacy-key".into();
    config.exchange.api_secret = "legacy-secret".into();
    config.telegram.enabled = true;
    config.telegram.bot_token = "legacy-token".into();
    config.telegram.chat_id = "1234".into();
    config.pairs = ["SOLUSDC", "BTCUSDT"]
        .map(|symbol| super::TradingPairConfig::new(symbol.into()))
        .to_vec();
    config.ensure_pair_list().unwrap();
    assert_eq!(config.exchange.api_key, "legacy-key");
    assert_eq!(config.telegram.bot_token, "legacy-token");
    assert!(config
        .pairs
        .iter()
        .all(|pair| pair.exchange.api_key.is_none() && pair.telegram.is_none()));
    let strategies = config.strategy_configs().unwrap();
    assert!(strategies
        .iter()
        .all(|strategy| strategy.exchange.api_key == "legacy-key"
            && strategy.telegram.bot_token == "legacy-token"));
    let mut cleared = strategies[0].clone();
    cleared.exchange.api_key.clear();
    cleared.exchange.api_secret.clear();
    cleared.telegram = Default::default();
    config.pairs[0].update_from(&cleared);
    let strategies = config.strategy_configs().unwrap();
    assert_eq!(strategies[0].exchange.api_key, "legacy-key");
    assert_eq!(strategies[1].exchange.api_key, "legacy-key");
}

#[test]
fn pair_overrides_migrate_once_to_first_pair_globals() {
    let mut config: AppConfig = serde_json::from_value(serde_json::json!({
        "exchange": {}, "server": {}, "pairs": [
            {"symbol":"SOLUSDC", "exchange":{"api_key":"first-key", "api_secret":"first-secret", "recv_window":8000, "sync_interval_secs":7},
             "telegram":{"enabled":true,"bot_token":"first-token","chat_id":"123"}},
            {"symbol":"BTCUSDT", "grid":{"grid_interval":"10"},
             "exchange":{"api_key":"second-key","api_secret":"second-secret"},
             "telegram":{"enabled":false}}
        ]
    })).unwrap();
    config.ensure_pair_list().unwrap();
    config.validate().unwrap();
    let configs = config.strategy_configs().unwrap();
    assert!(configs
        .iter()
        .all(|strategy| strategy.exchange.api_key == "first-key"
            && strategy.exchange.recv_window == 8000
            && strategy.exchange.sync_interval_secs == 7
            && strategy.telegram.bot_token == "first-token"));
    assert!(configs
        .iter()
        .all(|c| c.exchange.trading_mode() == crate::types::TradingMode::Live));
    assert_eq!(configs[1].grid.grid_interval, dec!(10));
    let serialized = serde_json::to_value(&config).unwrap();
    config.ensure_pair_list().unwrap();
    assert_eq!(serialized, serde_json::to_value(&config).unwrap());
    config.exchange.api_key = "new-global-key".into();
    config.ensure_pair_list().unwrap();
    assert!(config
        .strategy_configs()
        .unwrap()
        .iter()
        .all(|c| c.exchange.api_key == "new-global-key"));
    let mut non_default_first: AppConfig = serde_json::from_value(serde_json::json!({
        "exchange": {},
        "server": {},
        "pairs": [{"symbol": "BTCUSDT"}, {"symbol": "ETHUSDT"}]
    }))
    .unwrap();
    non_default_first.ensure_pair_list().unwrap();
    assert_eq!(non_default_first.exchange.symbol, "BTCUSDT");
}

#[test]
fn global_position_limit_defaults_and_validates() {
    let mut legacy = serde_json::to_value(AppConfig::default()).unwrap();
    legacy
        .as_object_mut()
        .unwrap()
        .remove("global_max_position_notional");
    let mut config: AppConfig = serde_json::from_value(legacy).unwrap();
    assert_eq!(config.global_max_position_notional, None);
    assert!(config.validate().is_ok());
    for value in [Decimal::ZERO, Decimal::NEGATIVE_ONE] {
        config.global_max_position_notional = Some(value);
        assert!(config.validate().is_err());
    }
    config.global_max_position_notional = Some(Decimal::ONE);
    assert!(config.validate().is_ok());
    let restored: AppConfig =
        serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
    assert_eq!(restored.global_max_position_notional, Some(Decimal::ONE));
}

#[test]
fn zero_available_margin_pause_defaults_and_round_trips() {
    let mut legacy = serde_json::to_value(AppConfig::default()).unwrap();
    legacy
        .as_object_mut()
        .unwrap()
        .remove("pause_on_zero_available_margin");
    let mut config: AppConfig = serde_json::from_value(legacy).unwrap();
    assert!(!config.pause_on_zero_available_margin);
    config.pause_on_zero_available_margin = true;
    let global = super::GlobalConfig::from_app(&config);
    let mut restored = AppConfig::default();
    global.apply_to(&mut restored);
    assert!(restored.pause_on_zero_available_margin);
    let restored: AppConfig =
        serde_json::from_str(&serde_json::to_string(&restored).unwrap()).unwrap();
    assert!(restored.pause_on_zero_available_margin);
}

#[test]
fn existing_config_without_telegram_still_loads() {
    let mut legacy = serde_json::to_value(AppConfig::default()).unwrap();
    legacy.as_object_mut().unwrap().remove("telegram");
    let config: AppConfig = serde_json::from_value(legacy).unwrap();
    assert!(!config.telegram.enabled);
    assert!(config.telegram.bot_token.is_empty());
    assert!(config.telegram.chat_id.is_empty());
}

#[test]
fn legacy_configs_keep_position_pause_disabled() {
    let config = AppConfig::default();
    assert!(!config.grid.pause_on_max_position);
    let mut legacy = serde_json::to_value(config).unwrap();
    legacy["grid"]
        .as_object_mut()
        .unwrap()
        .remove("pause_on_max_position");
    let restored: AppConfig = serde_json::from_value(legacy).unwrap();
    assert!(!restored.grid.pause_on_max_position);
}

#[test]
fn position_pause_requires_a_valid_limit() {
    let mut config = AppConfig::default();
    config.grid.pause_on_max_position = true;
    config.grid.max_position_usdc = None;
    assert!(config.validate().is_err());
    config.grid.max_position_usdc = Some(Decimal::ZERO);
    assert!(config.validate().is_err());
    config.grid.max_position_usdc = Some(dec!(1000));
    config.validate().unwrap();
    assert!(config.summary().pause_on_max_position);
}

#[test]
fn cancel_opening_requires_a_limit_and_excludes_pause() {
    let mut config = AppConfig::default();
    config.grid.cancel_opening_on_max_position = true;
    config.grid.max_position_usdc = None;
    assert!(config.validate().is_err());
    config.grid.max_position_usdc = Some(dec!(1000));
    config.validate().unwrap();
    config.grid.pause_on_max_position = true;
    assert!(config.validate().is_err());
}

#[test]
fn multi_pair_json_inherits_defaults_and_round_trips() {
    let config: AppConfig = serde_json::from_value(serde_json::json!({
        "exchange": {"api_key": "shared-key", "api_secret": "shared-secret"},
        "grid": {"grid_interval": "1", "order_amount_usdc": "50"},
        "server": {},
        "pairs": [
            {"symbol": "SOLUSDC"},
            {"symbol": "BTCUSDT", "grid": {"grid_interval": "10", "order_amount_usdc": "200", "buy_window": 3},
             "exchange": {}}
        ]
    })).unwrap();
    config.validate().unwrap();
    let configs = config.strategy_configs().unwrap();
    assert_eq!(configs.len(), 2);
    assert_eq!(configs[0].grid.grid_interval, dec!(1));
    assert_eq!(configs[0].grid.order_amount_usdc, dec!(50));
    assert_eq!(
        configs[0].exchange.trading_mode(),
        crate::types::TradingMode::Live
    );
    assert_eq!(configs[1].grid.grid_interval, dec!(10));
    assert_eq!(configs[1].grid.buy_window, 3);
    assert_eq!(configs[1].exchange.api_key, "shared-key");
    assert_eq!(
        configs[1].exchange.trading_mode(),
        crate::types::TradingMode::Live
    );
    assert!(configs.iter().all(|c| c.pairs.is_empty()));
    let json = serde_json::to_value(config).unwrap();
    let restored: AppConfig = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(json, serde_json::to_value(restored).unwrap());
}

#[test]
fn duplicate_symbols_and_invalid_individual_strategies_are_rejected() {
    let mut config = AppConfig {
        pairs: vec![super::TradingPairConfig::new("SOLUSDC".into()); 2],
        ..Default::default()
    };
    assert!(config
        .strategy_configs()
        .unwrap_err()
        .to_string()
        .contains("重复"));
    config.pairs[1].symbol = "btcusdt".into();
    assert!(config.validate().is_err());
    config.pairs[1].symbol = "BTCUSDT".into();
    config.pairs[1].grid = Some(super::GridConfig {
        grid_interval: Decimal::ZERO,
        ..Default::default()
    });
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("BTCUSDT"));
    config.pairs[1].grid = None;
    config.exchange.api_key = "key".into();
    config.exchange.api_secret.clear();
    assert!(config.validate().is_err());
}

#[test]
fn debug_redacts_secrets_and_bot_token_rejects_url_injection_chars() {
    let mut config = AppConfig::default();
    config.exchange.api_key = "live-api-key-value".into();
    config.exchange.api_secret = "live-api-secret-value".into();
    config.telegram.enabled = true;
    config.telegram.bot_token = "123456:valid-bot_token".into();
    config.telegram.chat_id = "987654".into();
    let mut pair = super::TradingPairConfig::new("SOLUSDC".into());
    pair.exchange.api_key = Some("legacy-pair-key".into());
    pair.exchange.api_secret = Some("legacy-pair-secret".into());
    let global = super::GlobalConfig::from_app(&config);

    let rendered = format!("{config:?} {pair:?} {global:?}");
    for secret in [
        "live-api-key-value",
        "live-api-secret-value",
        "123456:valid-bot_token",
        "legacy-pair-key",
        "legacy-pair-secret",
    ] {
        assert!(!rendered.contains(secret), "{rendered}");
    }
    assert!(rendered.contains("[REDACTED]"));
    assert!(config.validate().is_ok());

    for invalid in [
        "123:abc/../../evil",
        "123:abc?chat_id=1",
        "123:abc#frag",
        "123:abc\\path",
        "123:abc space",
        "123:abc\r\n",
        "123:abc\x00",
    ] {
        config.telegram.bot_token = invalid.into();
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("Telegram Bot Token 格式无效"),
            "{invalid:?}"
        );
        config.telegram.enabled = false;
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("Telegram Bot Token 格式无效"),
            "{invalid:?}"
        );
        config.telegram.enabled = true;
    }
}

#[test]
fn api_key_validation_rejects_whitespace_control_and_non_ascii_chars() {
    let mut config = AppConfig::default();
    config.exchange.api_secret = "valid-secret".into();
    for invalid in [
        "key with space",
        "key\nnewline",
        "key\x00null",
        "key\u{200B}zero-width",
        "中文key",
    ] {
        config.exchange.api_key = invalid.into();
        config.ensure_pair_list().unwrap();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(err.contains("API Key 格式无效"), "{invalid:?}: {err}");
    }
    config.exchange.api_key = "valid-ascii-api-key-123".into();
    config.ensure_pair_list().unwrap();
    assert!(config.validate().is_ok());
}

#[test]
fn sync_interval_secs_validation_accepts_bounds_and_rejects_out_of_range() {
    for valid in [1, super::MAX_SYNC_INTERVAL_SECS] {
        let mut config = AppConfig::default();
        config.exchange.sync_interval_secs = valid;
        config.ensure_pair_list().unwrap();
        assert!(config.validate().is_ok(), "valid={valid}");
    }
    for invalid in [0, super::MAX_SYNC_INTERVAL_SECS + 1, u64::MAX] {
        let mut config = AppConfig::default();
        config.exchange.sync_interval_secs = invalid;
        config.ensure_pair_list().unwrap();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(
            err.contains("同步间隔必须在 1-300 秒之间"),
            "invalid={invalid}: {err}"
        );
    }
}

#[test]
fn account_scope_is_deterministic_trimmed_and_isolates_modes_and_credentials() {
    let paper = super::ExchangeConfig::default();
    let paper_padded = super::ExchangeConfig {
        api_key: "   ".into(),
        api_secret: "\t\n".into(),
        ..Default::default()
    };
    let scope_paper = paper.account_scope();
    assert_eq!(scope_paper.len(), 16);
    assert!(scope_paper
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    assert_eq!(scope_paper, paper.account_scope());
    assert_eq!(scope_paper, paper_padded.account_scope());

    let live_a = super::ExchangeConfig {
        symbol: "SOLUSDC".into(),
        api_key: "alpha-key".into(),
        api_secret: "alpha-secret".into(),
        ..Default::default()
    };
    let live_a_other_symbol = super::ExchangeConfig {
        symbol: "BTCUSDT".into(),
        api_key: "  alpha-key ".into(),
        api_secret: " alpha-secret\n".into(),
        ..Default::default()
    };
    let live_b_key = super::ExchangeConfig {
        api_key: "bravo-key".into(),
        api_secret: "alpha-secret".into(),
        ..Default::default()
    };
    let live_b_secret = super::ExchangeConfig {
        api_key: "alpha-key".into(),
        api_secret: "bravo-secret".into(),
        ..Default::default()
    };
    let boundary_left = super::ExchangeConfig {
        api_key: "ab".into(),
        api_secret: "c".into(),
        ..Default::default()
    };
    let boundary_right = super::ExchangeConfig {
        api_key: "a".into(),
        api_secret: "bc".into(),
        ..Default::default()
    };

    assert_eq!(live_a.account_scope(), live_a_other_symbol.account_scope());
    assert_ne!(scope_paper, live_a.account_scope());
    assert_ne!(live_a.account_scope(), live_b_key.account_scope());
    assert_ne!(live_a.account_scope(), live_b_secret.account_scope());
    assert_ne!(
        boundary_left.account_scope(),
        boundary_right.account_scope()
    );
    assert!(!live_a.account_scope().contains("alpha"));
}

#[test]
fn api_key_and_secret_enforce_ascii_graphic_and_length_bounds() {
    let mut config = AppConfig::default();
    config.exchange.api_key = "k".repeat(256);
    config.exchange.api_secret = "s".repeat(256);
    config.ensure_pair_list().unwrap();
    assert!(config.validate().is_ok());

    config.exchange.api_key = "k".repeat(257);
    config.ensure_pair_list().unwrap();
    let key_err = format!("{:#}", config.validate().unwrap_err());
    assert!(key_err.contains("API Key 格式无效"));
    config.exchange.api_key = "valid-key".into();

    for invalid_secret in [
        " leading",
        "trailing ",
        "sec ret",
        "sec\nret",
        "sec\x00ret",
        "密钥secret",
        &"s".repeat(257),
    ] {
        config.exchange.api_secret = invalid_secret.into();
        config.ensure_pair_list().unwrap();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(
            err.contains("API Secret 格式无效"),
            "{invalid_secret:?}: {err}"
        );
    }
}

#[test]
fn telegram_bot_token_and_chat_id_enforce_format_and_length_bounds() {
    let mut config = AppConfig::default();
    config.telegram.enabled = true;
    config.telegram.bot_token = "t".repeat(256);
    for valid_chat in ["@channel_name", "-100123456", &"1".repeat(128)] {
        config.telegram.chat_id = valid_chat.into();
        assert!(config.validate().is_ok(), "{valid_chat}");
    }

    for invalid_token in ["123:abc%2f", "123:abc@evil.test", &"t".repeat(257)] {
        config.telegram.bot_token = invalid_token.into();
        config.telegram.chat_id = "-100123456".into();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(
            err.contains("Telegram Bot Token 格式无效"),
            "{invalid_token:?}: {err}"
        );
    }

    config.telegram.bot_token = "123456:ABC-DEF_valid".into();
    for invalid_chat in [
        " @channel_name",
        "-100123456 ",
        "123\n456",
        "123\x00456",
        "123\u{0085}456",
        &"c".repeat(129),
    ] {
        for enabled in [true, false] {
            config.telegram.enabled = enabled;
            config.telegram.chat_id = invalid_chat.into();
            let err = format!("{:#}", config.validate().unwrap_err());
            assert!(
                err.contains("Telegram Chat ID 格式无效"),
                "enabled={enabled}, chat={invalid_chat:?}: {err}"
            );
        }
    }
}

#[test]
fn ntfy_config_validates_server_url_topic_optional_token_and_legacy_defaults() {
    let mut legacy = serde_json::to_value(AppConfig::default()).unwrap();
    legacy.as_object_mut().unwrap().remove("ntfy");
    let loaded: AppConfig = serde_json::from_value(legacy).unwrap();
    assert!(!loaded.ntfy.enabled);
    assert_eq!(loaded.ntfy.server_url, super::DEFAULT_NTFY_SERVER_URL);
    assert!(loaded.ntfy.topic.is_empty());
    assert!(loaded.ntfy.token.is_empty());
    assert!(loaded.validate().is_ok());

    let mut config = AppConfig::default();
    config.ntfy.enabled = true;
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("启用 ntfy 通知前请填写 Topic"));

    for valid_url in [
        "https://ntfy.sh",
        "https://ntfy.sh/",
        "http://127.0.0.1:8080",
        "https://push.example.com:8443",
    ] {
        config.ntfy.server_url = valid_url.into();
        config.ntfy.topic = "Grid_Alerts-01".into();
        config.ntfy.token.clear();
        assert!(config.validate().is_ok(), "{valid_url}");
    }

    config.ntfy.token = "tk_validToken_123".into();
    assert!(config.validate().is_ok());
    let debug_str = format!("{:?}", config.ntfy);
    assert!(!debug_str.contains("Grid_Alerts-01"));
    assert!(!debug_str.contains("tk_validToken_123"));
    assert!(debug_str.contains("[REDACTED]"));

    for bad_url in [
        "ftp://ntfy.sh",
        "https://ntfy.sh/mytopic",
        "https://ntfy.sh?auth=1",
        "https://ntfy.sh#frag",
        "https://user:pass@ntfy.sh",
        " https://ntfy.sh",
    ] {
        config.ntfy.server_url = bad_url.into();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(err.contains("ntfy 服务地址格式无效"), "{bad_url:?}: {err}");
    }

    config.ntfy.server_url = "https://ntfy.sh".into();
    for bad_topic in [
        "bad/topic",
        "bad.topic",
        "bad topic",
        "中文topic",
        &"a".repeat(65),
    ] {
        config.ntfy.topic = bad_topic.into();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(err.contains("ntfy Topic 格式无效"), "{bad_topic:?}: {err}");
    }

    config.ntfy.topic = "valid_topic".into();
    for bad_token in ["Bearer tk_123", "tk\n123", "令牌", &"t".repeat(257)] {
        config.ntfy.token = bad_token.into();
        let err = format!("{:#}", config.validate().unwrap_err());
        assert!(
            err.contains("ntfy 访问令牌格式无效"),
            "{bad_token:?}: {err}"
        );
    }
}

#[test]
fn strategy_instance_config_round_trips_and_generates_unique_ids() {
    let id1 = super::new_strategy_id();
    let id2 = super::new_strategy_id();
    assert_ne!(id1, id2);
    assert!(id1.starts_with("st_"));
    assert!(super::validate_strategy_id(&id1).is_ok());
    assert!(super::validate_strategy_id("").is_err());
    assert!(super::validate_strategy_id("grid:SOLUSDC:long").is_err());
    assert!(super::validate_strategy_id("../bad").is_err());

    let mut config = AppConfig::default();
    config.exchange.symbol = "SOLUSDC".into();
    config.strategies = vec![super::StrategyInstanceConfig::new_grid(
        id1.clone(),
        "SOLUSDC".into(),
        Some("SOL 主力网格".into()),
        config.grid,
    )];
    let json = serde_json::to_value(&config).unwrap();
    let decoded: AppConfig = serde_json::from_value(json).unwrap();
    assert_eq!(decoded.strategies.len(), 1);
    assert_eq!(decoded.strategies[0].id, id1);
    assert_eq!(decoded.strategies[0].name.as_deref(), Some("SOL 主力网格"));
    assert_eq!(
        decoded.strategies[0].strategy.strategy_type(),
        super::StrategyType::Grid
    );
    assert!(decoded.validate().is_ok());
    let expanded = decoded.strategy_configs().unwrap();
    assert_eq!(expanded.len(), 1);
    assert_eq!(expanded[0].resolved_strategy_id(), id1);
    assert_eq!(expanded[0].strategy_name.as_deref(), Some("SOL 主力网格"));
}

#[test]
fn martingale_config_validates_ladder_bounds_sl_trailing_and_rsi() {
    let valid = super::MartingaleConfig::default();
    assert!(valid.validate().is_ok());

    let mut invalid_orders = valid.clone();
    invalid_orders.max_safety_orders = 16;
    assert!(invalid_orders.validate().is_err());

    let mut invalid_window = valid.clone();
    invalid_window.active_safety_window = invalid_window.max_safety_orders + 1;
    assert!(invalid_window.validate().is_err());

    let mut excessive_dev = valid.clone();
    excessive_dev.direction = crate::types::GridDirection::Long;
    excessive_dev.max_safety_orders = 10;
    excessive_dev.price_deviation_pct = dec!(10);
    excessive_dev.step_scale = dec!(1.2);
    assert!(excessive_dev.validate().is_err());

    let mut bad_sl = valid.clone();
    // default 1.5% with 1.2x over 5 orders -> D_N = 11.1624%
    bad_sl.stop_loss_pct = Some(dec!(11.0));
    assert!(bad_sl.validate().is_err());

    let mut bad_trailing = valid.clone();
    bad_trailing.trailing_tp_callback_pct = Some(bad_trailing.take_profit_pct);
    assert!(bad_trailing.validate().is_err());

    let mut bad_rsi = valid.clone();
    bad_rsi.entry_rsi = Some(super::RsiFilterConfig {
        interval: "15m".into(),
        period: 1,
        threshold: dec!(35),
    });
    assert!(bad_rsi.validate().is_err());

    let mut bad_ema = valid.clone();
    bad_ema.trend_ema_filter = Some(super::TrendEmaFilterConfig {
        interval: "1h".into(),
        period: 4,
    });
    assert!(bad_ema.validate().is_err());

    let mut bad_ema_interval = valid.clone();
    bad_ema_interval.trend_ema_filter = Some(super::TrendEmaFilterConfig {
        interval: "7m".into(),
        period: 50,
    });
    assert!(bad_ema_interval.validate().is_err());

    let mut bad_cooldown = valid.clone();
    bad_cooldown.stop_loss_cooldown_bars = 201;
    assert!(bad_cooldown.validate().is_err());
}

#[test]
fn same_symbol_grid_long_and_martingale_short_coexist_cleanly() {
    let mut grid_long = AppConfig::default();
    grid_long.exchange.symbol = "BTCUSDC".into();
    grid_long.grid.direction = crate::types::GridDirection::Long;

    let mg_short = super::MartingaleConfig {
        direction: crate::types::GridDirection::Short,
        ..Default::default()
    };

    let mut root = AppConfig::default();
    root.exchange.symbol = "BTCUSDC".into();
    root.strategies = vec![
        super::StrategyInstanceConfig::new_grid(
            super::new_strategy_id(),
            "BTCUSDC".into(),
            Some("BTC 多头网格".into()),
            grid_long.grid,
        ),
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: Some("BTC 空头马丁".into()),
            strategy: super::StrategyConfig::Martingale(mg_short),
        },
    ];
    assert!(root.validate().is_ok());
    let expanded = root.strategy_configs().unwrap();
    assert_eq!(expanded.len(), 2);
    assert_eq!(expanded[0].strategy_type(), super::StrategyType::Grid);
    assert_eq!(expanded[1].strategy_type(), super::StrategyType::Martingale);
}

#[test]
fn trend_config_validates_templates_sizing_bounds_and_risk_guards() {
    let valid = super::TrendConfig::default();
    assert!(valid.validate().is_ok());

    let mut bad_interval = valid.clone();
    bad_interval.kline_interval = "2m".into();
    assert!(bad_interval.validate().is_err());

    let mut bad_atr = valid.clone();
    bad_atr.atr_period = 1;
    assert!(bad_atr.validate().is_err());

    let mut bad_ema = valid.clone();
    bad_ema.template = super::TrendTemplateConfig::DualEma {
        fast_period: 20,
        slow_period: 20,
        min_spread_pct: dec!(0.1),
        cooldown_bars: 1,
    };
    assert!(bad_ema.validate().is_err());

    let mut bad_spread = valid.clone();
    bad_spread.template = super::TrendTemplateConfig::DualEma {
        fast_period: 12,
        slow_period: 26,
        min_spread_pct: dec!(11),
        cooldown_bars: 1,
    };
    assert!(bad_spread.validate().is_err());

    let mut bad_supertrend = valid.clone();
    bad_supertrend.template = super::TrendTemplateConfig::Supertrend {
        atr_period: 10,
        multiplier: dec!(0.2),
        stop_mode: super::SupertrendStopMode::TighterOfBoth,
    };
    assert!(bad_supertrend.validate().is_err());

    let mut bad_risk_sizing = valid.clone();
    bad_risk_sizing.sizing = super::TrendSizingMode::FixedRiskAtr {
        risk_usdc: Decimal::ZERO,
        atr_period: 14,
        stop_atr_mult: dec!(2.5),
        max_position_usdc: dec!(1000),
    };
    assert!(bad_risk_sizing.validate().is_err());

    let mut bad_debounce = valid.clone();
    bad_debounce.sl_update_debounce_pct = dec!(11);
    assert!(bad_debounce.validate().is_err());

    let mut bad_adx_period = valid.clone();
    bad_adx_period.adx_filter = Some(super::AdxFilterConfig {
        period: 1,
        min_adx: dec!(20),
    });
    assert!(bad_adx_period.validate().is_err());

    let mut bad_adx_min = valid.clone();
    bad_adx_min.adx_filter = Some(super::AdxFilterConfig {
        period: 14,
        min_adx: dec!(101),
    });
    assert!(bad_adx_min.validate().is_err());
}

#[test]
fn profitability_filter_fields_deserialize_with_backward_compatible_defaults() {
    let mg: super::MartingaleConfig = serde_json::from_str(r#"{"direction":"LONG"}"#).unwrap();
    assert_eq!(mg.trend_ema_filter, None);
    assert_eq!(mg.stop_loss_cooldown_bars, 0);
    assert!(mg.validate().is_ok());

    let tr: super::TrendConfig = serde_json::from_str(r#"{"direction":"BOTH"}"#).unwrap();
    assert_eq!(tr.adx_filter, None);
    assert!(tr.validate().is_ok());
}

#[test]
fn trend_both_leg_conflicts_exclusively_with_long_short_and_both() {
    let trend_both = super::TrendConfig {
        direction: super::TrendDirectionMode::Both,
        ..Default::default()
    };
    let trend_long = super::TrendConfig {
        direction: super::TrendDirectionMode::Long,
        ..Default::default()
    };
    let trend_short = super::TrendConfig {
        direction: super::TrendDirectionMode::Short,
        ..Default::default()
    };

    let mut cfg = AppConfig::default();
    cfg.exchange.symbol = "BTCUSDC".into();
    cfg.strategies = vec![
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: Some("CTA 双向".into()),
            strategy: super::StrategyConfig::Trend(trend_both.clone()),
        },
        super::StrategyInstanceConfig::new_grid(
            super::new_strategy_id(),
            "BTCUSDC".into(),
            Some("BTC 多头网格".into()),
            cfg.grid,
        ),
    ];
    assert!(cfg.validate().is_err(), "Both vs Long must conflict");

    // Long Trend + Short Grid on same symbol is allowed cleanly.
    cfg.strategies = vec![
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: Some("CTA 多".into()),
            strategy: super::StrategyConfig::Trend(trend_long),
        },
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: Some("CTA 空".into()),
            strategy: super::StrategyConfig::Trend(trend_short),
        },
    ];
    assert!(cfg.validate().is_ok());

    // Two Both strategies on same symbol conflict.
    cfg.strategies = vec![
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: None,
            strategy: super::StrategyConfig::Trend(trend_both.clone()),
        },
        super::StrategyInstanceConfig {
            id: super::new_strategy_id(),
            symbol: "BTCUSDC".into(),
            name: None,
            strategy: super::StrategyConfig::Trend(trend_both),
        },
    ];
    assert!(cfg.validate().is_err());
}
