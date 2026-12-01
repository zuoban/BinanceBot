use super::*;
use crate::config::NtfyConfig;
use crate::types::{
    BotStatus, GridDirection, HourlyTradeCount, HourlyTradeStats, OrderSide, PositionInfo,
    TickerInfo, TradeRecord, TradingMode,
};
use chrono::Duration;
use rust_decimal_macros::dec;

fn sample_trade(side: OrderSide) -> TradeRecord {
    TradeRecord {
        strategy_id: None,
        strategy_type: None,
        position_side: None,
        trade_id: "1".into(),
        client_order_id: "order-1".into(),
        symbol: "SOLUSDC".into(),
        mode: TradingMode::Live,
        side,
        price: dec!(123.4500),
        quantity: dec!(2),
        amount_usdc: dec!(246.90),
        realized_pnl: dec!(3.25),
        commission: Decimal::ZERO,
        commission_asset: None,
        pnl_verified: true,
        is_maker: true,
        timestamp: DateTime::parse_from_rfc3339("2026-10-01T12:26:00Z")
            .unwrap()
            .with_timezone(&Utc),
        note: String::new(),
    }
}

#[test]
fn formats_ntfy_trade_risk_daily_and_test_messages_as_plain_title_and_body() {
    let trade = sample_trade(OrderSide::Sell);
    let start = trade.timestamp - Duration::hours(2);
    let stats = HourlyTradeStats {
        window_start: start,
        window_end: trade.timestamp,
        realized_pnl: Decimal::ZERO,
        pending_pnl_count: 0,
        buckets: vec![HourlyTradeCount {
            hour_start: trade.timestamp - Duration::minutes(10),
            buy_count: 4,
            sell_count: 3,
        }],
    };
    let context = TradeNotificationContext::for_trade(&trade, Some(&stats), trade.timestamp, 3)
        .with_position(
            &trade,
            &PositionInfo {
                symbol: "SOLUSDC".into(),
                size: dec!(10),
                mark_price: dec!(123.45),
                ..Default::default()
            },
            &TickerInfo::default(),
        )
        .with_direction(GridDirection::Long);

    let (title, body) = format_ntfy_trade_message(&trade, &context);
    assert_eq!(title, "🔴 SELL｜SOLUSDC｜123.45｜246.90 USDC");
    assert_eq!(
        body,
        "成交笔数：3D｜3H\n持仓金额：1234.50 USDC\n已实现盈亏：+3.2500 USDC"
    );

    let now = DateTime::parse_from_rfc3339("2026-10-11T18:26:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let (risk_title, risk_body) = format_ntfy_global_risk_message("余额 < 0 & 风控", now);
    assert_eq!(risk_title, "⚠️ 全局风控已触发");
    assert_eq!(
        risk_body,
        "原因：余额 < 0 & 风控\n时间：2026-10-12 02:26:00（北京时间）"
    );

    let (test_title, test_body) = format_ntfy_test_message(now);
    assert_eq!(test_title, "✅ Grid Console 测试消息");
    assert_eq!(
        test_body,
        "通知渠道可用。\n时间：2026-10-12 02:26:00（北京时间）"
    );

    let snapshot = crate::snapshots::DailySnapshot {
        date: "2026-11-09".into(),
        window_start: now - Duration::days(1),
        window_end: now,
        generated_at: now,
        accounts: Vec::new(),
        positions: Vec::new(),
        pair_positions: Vec::new(),
        trades: Vec::new(),
    };
    let (daily_title, daily_body) = format_ntfy_daily_snapshot_message(&snapshot);
    assert_eq!(daily_title, "📊 每日运行数据快照（2026-11-09）");
    assert!(daily_body.contains("【账户概览】\n暂无账户数据"));
    assert!(!daily_body.contains("<b>"));

    let reverse_ok = ReverseNotification {
        symbol: "SOLUSDC".into(),
        mode: TradingMode::Live,
        from_direction: GridDirection::Long,
        to_direction: GridDirection::Short,
        effective_direction: GridDirection::Short,
        closed_qty: dec!(2.50),
        close_avg_price: Some(dec!(120.50)),
        opened_qty: dec!(2.50),
        open_avg_price: Some(dec!(120.40)),
        status: BotStatus::Running,
        failure_reason: None,
        timestamp: now,
    };
    let (rev_title, rev_body) = format_ntfy_reverse_message(&reverse_ok);
    assert_eq!(rev_title, "🔄 反手交易已完成｜SOLUSDC｜实盘");
    assert_eq!(
        rev_body,
        "方向变更：做多 → 做空\n仓位执行：平仓 2.5 @ 120.5，反向开仓 2.5 @ 120.4\n当前状态：运行中\n时间：2026-10-12 02:26:00（北京时间）"
    );

    let reverse_flat = ReverseNotification {
        symbol: "ETHUSDC".into(),
        mode: TradingMode::Paper,
        from_direction: GridDirection::Short,
        to_direction: GridDirection::Long,
        effective_direction: GridDirection::Long,
        closed_qty: Decimal::ZERO,
        close_avg_price: None,
        opened_qty: Decimal::ZERO,
        open_avg_price: None,
        status: BotStatus::Paused,
        failure_reason: None,
        timestamp: now,
    };
    let (flat_title, flat_body) = format_ntfy_reverse_message(&reverse_flat);
    assert_eq!(flat_title, "🔄 反手交易已完成｜ETHUSDC｜模拟盘");
    assert_eq!(
        flat_body,
        "方向变更：做空 → 做多\n仓位执行：空仓切换方向（未提交市价单）\n当前状态：已暂停\n时间：2026-10-12 02:26:00（北京时间）"
    );

    let reverse_err = ReverseNotification {
        symbol: "BTCUSDC".into(),
        mode: TradingMode::Live,
        from_direction: GridDirection::Long,
        to_direction: GridDirection::Short,
        effective_direction: GridDirection::Long,
        closed_qty: dec!(0.10),
        close_avg_price: Some(dec!(65000.00)),
        opened_qty: Decimal::ZERO,
        open_avg_price: None,
        status: BotStatus::Paused,
        failure_reason: Some("余额 < 0 & 异常".into()),
        timestamp: now,
    };
    let (err_title, err_body) = format_ntfy_reverse_message(&reverse_err);
    assert_eq!(err_title, "⚠️ 反手交易异常暂停｜BTCUSDC｜实盘");
    assert_eq!(
        err_body,
        "方向变更：做多 → 做空（当前仍为做多）\n仓位执行：平仓 0.1 @ 65000，反向开仓 0\n当前状态：已暂停\n异常说明：余额 < 0 & 异常\n时间：2026-10-12 02:26:00（北京时间）"
    );
}

#[test]
fn truncate_utf8_bytes_preserves_multibyte_boundaries_and_byte_budget() {
    let short = "🟢 正常短消息".to_string();
    assert_eq!(
        truncate_utf8_bytes(
            short.clone(),
            MAX_NTFY_MESSAGE_BYTES,
            MESSAGE_TRUNCATION_SUFFIX
        ),
        short
    );

    for pad in 0..8 {
        let oversized = format!("{}{}", "x".repeat(pad), "📊中文🟢".repeat(600));
        let out = truncate_utf8_bytes(oversized, MAX_NTFY_MESSAGE_BYTES, MESSAGE_TRUNCATION_SUFFIX);
        assert!(out.len() <= MAX_NTFY_MESSAGE_BYTES, "len={}", out.len());
        assert!(out.ends_with(MESSAGE_TRUNCATION_SUFFIX));
    }
}

#[tokio::test]
async fn send_message_supports_optional_bearer_auth_and_validates_inputs_and_responses() {
    use axum::{
        http::{HeaderMap, StatusCode},
        routing::post,
        Json, Router,
    };

    let notifier = NtfyNotifier::with_client(reqwest::Client::new());
    for (url, topic, token, expected) in [
        (
            "https://ntfy.sh/subpath",
            "grid_1",
            "",
            "ntfy 服务地址格式无效",
        ),
        ("ftp://ntfy.sh", "grid_1", "", "ntfy 服务地址格式无效"),
        ("https://ntfy.sh", "bad/topic", "", "ntfy Topic 格式无效"),
        ("https://ntfy.sh", "", "", "ntfy Topic 不能为空"),
        (
            "https://ntfy.sh",
            "grid_1",
            "bad token",
            "ntfy 访问令牌格式无效",
        ),
    ] {
        let cfg = NtfyConfig {
            enabled: true,
            server_url: url.into(),
            topic: topic.into(),
            token: token.into(),
        };
        let err = notifier
            .send_test_message(&cfg)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(expected), "{err}");
    }

    let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().route(
        "/",
        post(
            move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                let tx = seen_tx.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let topic = body["topic"].as_str().unwrap_or("").to_string();
                    let _ = tx.send((auth.clone(), body));
                    match topic.as_str() {
                        "auth_topic" if auth != "Bearer tk_valid_token" => (
                            StatusCode::FORBIDDEN,
                            serde_json::json!({"code": 40301, "http": 403, "error": "unauthorized"})
                                .to_string(),
                        ),
                        "html_502" => (
                            StatusCode::BAD_GATEWAY,
                            "<!DOCTYPE html><html><body>502 Bad Gateway</body></html>".into(),
                        ),
                        "oversized" => (StatusCode::OK, "x".repeat(16 * 1024)),
                        "wrong_topic" => (
                            StatusCode::OK,
                            serde_json::json!({"id": "msg-1", "topic": "other_topic"}).to_string(),
                        ),
                        "missing_id" => (StatusCode::OK, "{}".into()),
                        _ => (
                            StatusCode::OK,
                            serde_json::json!({"id": "msg-ok", "event": "message", "topic": topic})
                                .to_string(),
                        ),
                    }
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // Public topic without token
    notifier
        .send_test_message(&NtfyConfig {
            enabled: true,
            server_url: server_url.clone(),
            topic: "public_grid".into(),
            token: String::new(),
        })
        .await
        .unwrap();
    let (auth, body) = seen_rx.recv().await.unwrap();
    assert_eq!(auth, "");
    assert_eq!(body["topic"], "public_grid");
    assert_eq!(body["priority"], 3);

    // Protected topic rejected without token, accepted with Bearer token
    let forbidden = notifier
        .send_test_message(&NtfyConfig {
            enabled: true,
            server_url: server_url.clone(),
            topic: "auth_topic".into(),
            token: String::new(),
        })
        .await
        .unwrap_err()
        .to_string();
    assert!(forbidden.contains("unauthorized"), "{forbidden}");

    notifier
        .send_global_risk_notification(
            &NtfyConfig {
                enabled: true,
                server_url: server_url.clone(),
                topic: "auth_topic".into(),
                token: "tk_valid_token".into(),
            },
            "保证金不足",
        )
        .await
        .unwrap();
    let _ = seen_rx.recv().await.unwrap();
    let (auth_ok, risk_body) = seen_rx.recv().await.unwrap();
    assert_eq!(auth_ok, "Bearer tk_valid_token");
    assert_eq!(risk_body["priority"], 4);

    let hedge = crate::telegram::HedgeModeAlert {
        strategy_id: "st_sol01".into(),
        symbol: "SOLUSDC".into(),
        strategy_type: crate::config::StrategyType::Grid,
        position_side: crate::config::PositionLegScope::Short,
        detail: "检测到单向持仓模式".into(),
        timestamp: Utc::now(),
    };
    notifier
        .send_hedge_mode_alert(
            &NtfyConfig {
                enabled: true,
                server_url: server_url.clone(),
                topic: "auth_topic".into(),
                token: "tk_valid_token".into(),
            },
            &hedge,
        )
        .await
        .unwrap();
    let (_, hedge_body) = seen_rx.recv().await.unwrap();
    assert_eq!(hedge_body["priority"], 4);
    assert!(hedge_body["title"]
        .as_str()
        .unwrap()
        .contains("未开启双向持仓模式｜SOLUSDC"));

    let anomaly = crate::telegram::DualLegAnomalyAlert {
        strategy_id: "st_btc01".into(),
        symbol: "BTCUSDC".into(),
        strategy_type: crate::config::StrategyType::Grid,
        long_size: dec!(1.2),
        short_size: dec!(-0.4),
        timestamp: Utc::now(),
    };
    notifier
        .send_dual_leg_anomaly_alert(
            &NtfyConfig {
                enabled: true,
                server_url: server_url.clone(),
                topic: "auth_topic".into(),
                token: "tk_valid_token".into(),
            },
            &anomaly,
        )
        .await
        .unwrap();
    let (_, anomaly_body) = seen_rx.recv().await.unwrap();
    assert_eq!(anomaly_body["priority"], 4);
    assert!(anomaly_body["title"]
        .as_str()
        .unwrap()
        .contains("双向异常持仓｜BTCUSDC"));

    // Martingale round notification: StopLoss -> priority 4, TakeProfit -> priority 3
    let sl_round = crate::telegram::MartingaleRoundNotification {
        strategy_id: "st_mg01".into(),
        symbol: "BTCUSDC".into(),
        strategy_name: None,
        mode: TradingMode::Live,
        direction: GridDirection::Long,
        round_id: 2,
        outcome: crate::telegram::MartingaleRoundOutcome::StopLoss,
        filled_safety_orders: 5,
        max_safety_orders: 5,
        net_pnl: dec!(-42.5),
        duration_secs: 600,
        auto_restart: false,
        timestamp: Utc::now(),
    };
    let ntfy_ok = NtfyConfig {
        enabled: true,
        server_url: server_url.clone(),
        topic: "auth_topic".into(),
        token: "tk_valid_token".into(),
    };
    notifier
        .send_martingale_round_notification(&ntfy_ok, &sl_round)
        .await
        .unwrap();
    let (_, sl_body) = seen_rx.recv().await.unwrap();
    assert_eq!(sl_body["priority"], 4);
    assert!(sl_body["title"]
        .as_str()
        .unwrap()
        .contains("轮次 #2 硬止损触发平仓｜BTCUSDC｜实盘"));
    assert!(sl_body["message"]
        .as_str()
        .unwrap()
        .contains("已按配置触发止损并自动暂停"));

    let mut tp_round = sl_round.clone();
    tp_round.outcome = crate::telegram::MartingaleRoundOutcome::TakeProfit;
    tp_round.net_pnl = dec!(12.34);
    tp_round.auto_restart = true;
    notifier
        .send_martingale_round_notification(&ntfy_ok, &tp_round)
        .await
        .unwrap();
    let (_, tp_body) = seen_rx.recv().await.unwrap();
    assert_eq!(tp_body["priority"], 3);
    assert!(tp_body["title"]
        .as_str()
        .unwrap()
        .contains("轮次 #2 固定止盈结清｜BTCUSDC｜实盘"));
    assert!(tp_body["message"]
        .as_str()
        .unwrap()
        .contains("自动准备下一轮"));

    // CTA Trend notification: StopLoss -> priority 4, Entry -> priority 3
    let trend_sl = crate::telegram::TrendTradeNotification {
        strategy_id: "st_tr01".into(),
        symbol: "ETHUSDC".into(),
        strategy_name: None,
        mode: TradingMode::Live,
        template_label: "唐奇安突破",
        signal_direction: GridDirection::Long,
        kind: crate::telegram::TrendEventKind::StopLoss,
        execution_price: dec!(2500),
        quantity: dec!(0.5),
        stop_loss_price: Some(dec!(2450)),
        net_pnl: Some(dec!(-25)),
        reason: "ATR 硬止损".into(),
        timestamp: Utc::now(),
    };
    notifier
        .send_trend_notification(&ntfy_ok, &trend_sl)
        .await
        .unwrap();
    let (_, tr_sl_body) = seen_rx.recv().await.unwrap();
    assert_eq!(tr_sl_body["priority"], 4);
    assert!(tr_sl_body["title"]
        .as_str()
        .unwrap()
        .contains("[趋势 · 做多] ATR 硬止损触发｜ETHUSDC｜实盘"));

    let mut trend_entry = trend_sl.clone();
    trend_entry.kind = crate::telegram::TrendEventKind::Entry;
    trend_entry.net_pnl = None;
    notifier
        .send_trend_notification(&ntfy_ok, &trend_entry)
        .await
        .unwrap();
    let (_, tr_entry_body) = seen_rx.recv().await.unwrap();
    assert_eq!(tr_entry_body["priority"], 3);
    assert!(tr_entry_body["title"]
        .as_str()
        .unwrap()
        .contains("[趋势 · 做多] 信号开仓｜ETHUSDC｜实盘"));

    // Gateway HTML, oversized, wrong topic, and missing id are all rejected cleanly
    for (topic, expected) in [
        ("html_502", "upstream HTML error response"),
        ("oversized", "ntfy returned an invalid response"),
        ("wrong_topic", "ntfy returned an invalid response"),
        ("missing_id", "ntfy returned an invalid response"),
    ] {
        let err = notifier
            .send_test_message(&NtfyConfig {
                enabled: true,
                server_url: server_url.clone(),
                topic: topic.into(),
                token: String::new(),
            })
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(expected), "{topic}: {err}");
        assert!(!err.contains("<html"), "{topic}: {err}");
    }
    server.abort();
}
