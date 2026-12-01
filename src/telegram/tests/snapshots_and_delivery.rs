use crate::config::TelegramConfig;
use crate::telegram::{format_daily_snapshot_message, truncate_telegram_html, TelegramNotifier};
use crate::types::{GridDirection, TradingMode};
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

#[test]
fn formats_daily_snapshot_message_with_accounts_trades_pnl_and_positions() {
    let generated_at = DateTime::parse_from_rfc3339("2026-11-09T16:00:05Z")
        .unwrap()
        .with_timezone(&Utc);
    let window_end = DateTime::parse_from_rfc3339("2026-11-09T16:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let window_start = window_end - Duration::days(1);
    let snapshot = crate::snapshots::DailySnapshot {
        date: "2026-11-09".into(),
        window_start,
        window_end,
        generated_at,
        accounts: vec![crate::snapshots::DailyAccountGroup {
            mode: TradingMode::Live,
            asset: "USDC".into(),
            account_id: Some("acc-1".into()),
            count: 2,
            equity: Some(dec!(11254.48)),
            available: Some(dec!(3878.03)),
            wallet: Some(dec!(10000)),
            unrealized: Some(dec!(1254.48)),
        }],
        positions: vec![crate::snapshots::DailyPositionGroup {
            mode: TradingMode::Live,
            asset: "USDC".into(),
            count: 2,
            long: Some(dec!(2469.00)),
            short: Some(dec!(500.00)),
            total: Some(dec!(2969.00)),
        }],
        pair_positions: vec![
            crate::snapshots::DailyPositionItem {
                strategy_id: None,
                strategy_type: None,
                position_side: None,
                symbol: "SOLUSDC".into(),
                mode: TradingMode::Live,
                direction: GridDirection::Long,
                status: crate::types::BotStatus::Running,
                size: dec!(20),
                entry_price: dec!(120),
                mark_price: Some(dec!(123.45)),
                position_amount: Some(dec!(2469.00)),
                unrealized_pnl: Some(dec!(69.00)),
            },
            crate::snapshots::DailyPositionItem {
                strategy_id: None,
                strategy_type: None,
                position_side: None,
                symbol: "ETHUSDC".into(),
                mode: TradingMode::Live,
                direction: GridDirection::Short,
                status: crate::types::BotStatus::Paused,
                size: Decimal::ZERO,
                entry_price: Decimal::ZERO,
                mark_price: Some(dec!(2500)),
                position_amount: Some(Decimal::ZERO),
                unrealized_pnl: Some(Decimal::ZERO),
            },
        ],
        trades: vec![crate::snapshots::DailyTradeGroup {
            strategy_id: None,
            strategy_type: None,
            position_side: None,
            symbol: "SOLUSDC".into(),
            mode: TradingMode::Live,
            buy_count: 12,
            sell_count: 15,
            realized_pnl: dec!(45.6789),
            pending_pnl_count: 1,
        }],
    };
    let message = format_daily_snapshot_message(&snapshot);
    assert!(message.contains("<b>📊 每日运行数据快照（2026-11-09）</b>"));
    assert!(message.contains(
        "· 实盘 USDC：权益 11254.48 USDC｜可用 3878.03 USDC（38.78%）｜浮盈 +1254.48 USDC"
    ));
    assert!(message.contains("· 成交笔数：27 笔（买 12 / 卖 15）"));
    assert!(message.contains("· 实盘 USDC：+45.6789 USDC（1 笔待同步）"));
    assert!(
        message.contains("· 实盘 USDC：总持仓 2969.00 USDC（多 2469.00 USDC / 空 500.00 USDC）")
    );
    assert!(message.contains("  - SOLUSDC（多 20）：2469.00 USDC｜浮盈 +69.00 USDC"));
    assert!(!message.contains("ETHUSDC"));
    assert!(message.contains("生成时间：2026-11-10 00:00:05（北京时间）"));
}

#[test]
fn daily_snapshot_message_saturates_extreme_trade_counts_and_pnl() {
    let now = Utc::now();
    let snapshot = crate::snapshots::DailySnapshot {
        date: "2026-11-09".into(),
        window_start: now - Duration::days(1),
        window_end: now,
        generated_at: now,
        accounts: Vec::new(),
        positions: Vec::new(),
        pair_positions: Vec::new(),
        trades: vec![
            crate::snapshots::DailyTradeGroup {
                strategy_id: None,
                strategy_type: None,
                position_side: None,
                symbol: "SOLUSDC".into(),
                mode: TradingMode::Live,
                buy_count: u64::MAX,
                sell_count: u64::MAX,
                realized_pnl: Decimal::MAX,
                pending_pnl_count: u64::MAX,
            },
            crate::snapshots::DailyTradeGroup {
                strategy_id: None,
                strategy_type: None,
                position_side: None,
                symbol: "BTCUSDC".into(),
                mode: TradingMode::Live,
                buy_count: 10,
                sell_count: 20,
                realized_pnl: Decimal::ONE,
                pending_pnl_count: 5,
            },
        ],
    };
    let message = format_daily_snapshot_message(&snapshot);
    assert!(message.contains(&format!(
        "成交笔数：{max} 笔（买 {max} / 卖 {max}）",
        max = u64::MAX
    )));
}

fn tg_cfg(bot_token: &str, chat_id: &str) -> TelegramConfig {
    TelegramConfig {
        enabled: true,
        bot_token: bot_token.into(),
        chat_id: chat_id.into(),
    }
}

#[tokio::test]
async fn send_message_validates_trims_bounds_gateway_responses_and_summarizes_errors() {
    use axum::{http::StatusCode, routing::post, Json, Router};

    let offline = TelegramNotifier::with_base_url(
        crate::exchange::client::shared_http_client(),
        "http://127.0.0.1:1".into(),
    );
    for (tok, chat, expected) in [
        (
            "123:abc/../../getMe",
            "12345",
            "Telegram Bot Token 格式无效",
        ),
        ("123:abc?foo=1", "12345", "Telegram Bot Token 格式无效"),
        ("123:abc#frag", "12345", "Telegram Bot Token 格式无效"),
        ("123:abc\\x", "12345", "Telegram Bot Token 格式无效"),
        (
            "123456:valid-token",
            "123\n456",
            "Telegram Chat ID 格式无效",
        ),
    ] {
        let err = offline
            .send_test_message(&tg_cfg(tok, chat))
            .await
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{err}");
    }

    let route = format!("/bot{}/sendMessage", "123456:valid-token");
    let app = Router::new().route(
        &route,
        post(|Json(body): Json<serde_json::Value>| async move {
            let html = "<!DOCTYPE html><html><body>502 Bad Gateway</body></html>";
            let payload = if body["chat_id"] == "999" {
                format!("<html><body>{}</body></html>", "x".repeat(16 * 1024))
            } else {
                serde_json::json!({ "ok": false, "description": html }).to_string()
            };
            (StatusCode::BAD_GATEWAY, payload)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let notifier =
        TelegramNotifier::with_base_url(crate::exchange::client::shared_http_client(), url);
    let err_502 = notifier
        .send_test_message(&tg_cfg("123456:valid-token", "999"))
        .await
        .unwrap_err()
        .to_string();
    assert!(err_502.contains("Telegram returned an invalid response (HTTP 502"));
    let padded_token = format!("  {}  ", "123456:valid-token");
    let summary_err = notifier
        .send_test_message(&tg_cfg(&padded_token, "  987654  "))
        .await
        .unwrap_err()
        .to_string();
    assert!(!summary_err.contains("<html") && summary_err.contains("upstream HTML error response"));
    server.abort();
}

fn rendered_utf16_units_and_balanced_bold(html: &str) -> (usize, bool) {
    let (mut idx, mut units, mut depth) = (0usize, 0usize, 0usize);
    while idx < html.len() {
        let rest = &html[idx..];
        if rest.starts_with("<b>") {
            depth += 1;
            idx += 3;
        } else if rest.starts_with("</b>") {
            if depth == 0 {
                return (units, false);
            }
            depth -= 1;
            idx += 4;
        } else if let Some(entity) = ["&amp;", "&lt;", "&gt;", "&quot;"]
            .into_iter()
            .find(|e| rest.starts_with(e))
        {
            units += 1;
            idx += entity.len();
        } else {
            if rest.starts_with('&') || rest.starts_with('<') {
                return (units, false);
            }
            let ch = rest.chars().next().unwrap();
            units += ch.len_utf16();
            idx += ch.len_utf8();
        }
    }
    (units, depth == 0)
}

#[test]
fn truncate_telegram_html_preserves_within_limit_and_truncates_entities_bold_and_surrogates() {
    // 4096 rendered UTF-16 units with <b>...</b>, &amp;, and emojis passes unchanged.
    let exact = format!("<b>📊🟢{}</b>{}", "&amp;".repeat(100), "a".repeat(3992));
    let (exact_units, exact_balanced) = rendered_utf16_units_and_balanced_bold(&exact);
    assert_eq!(exact_units, 4096);
    assert!(exact_balanced);
    assert_eq!(truncate_telegram_html(exact.clone()), exact);

    // Oversized inside open <b> with &amp; and surrogate-pair emojis truncates <= 4096 with balanced <b>...</b>.
    let oversized_bold = format!(
        "<b>📊 每日快照 🟢 {}</b>",
        "&amp;📊🟢&lt;&gt;&quot;".repeat(700)
    );
    let truncated = truncate_telegram_html(oversized_bold);
    assert!(truncated.ends_with("</b>\n…（已截断）"), "{truncated}");
    let (units, balanced) = rendered_utf16_units_and_balanced_bold(&truncated);
    assert!(units <= 4096, "rendered UTF-16 units {units} > 4096");
    assert!(balanced, "unbalanced HTML or split entity: {truncated}");

    // Boundary check right on &amp; and emoji surrogate pair at unit 4089.
    for filler_len in [4087, 4088, 4089] {
        let tricky = format!(
            "{}<b>&amp;🟢📊</b>{}",
            "x".repeat(filler_len),
            "y".repeat(20)
        );
        let out = truncate_telegram_html(tricky);
        let (u, ok) = rendered_utf16_units_and_balanced_bold(&out);
        assert!(u <= 4096 && ok, "filler={filler_len}, units={u}, out={out}");
    }
}

#[test]
fn formats_hedge_mode_and_dual_leg_anomaly_alerts() {
    let now = DateTime::parse_from_rfc3339("2026-10-11T18:26:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let hedge = crate::telegram::HedgeModeAlert {
        strategy_id: "st_sol01".into(),
        symbol: "SOLUSDC".into(),
        strategy_type: crate::config::StrategyType::Grid,
        position_side: crate::config::PositionLegScope::Long,
        detail: "交易所返回 <single>".into(),
        timestamp: now,
    };
    let (h_title, h_body) = crate::telegram::format_hedge_mode_plain_parts(&hedge);
    assert_eq!(h_title, "⚠️ 未开启双向持仓模式｜SOLUSDC");
    assert!(h_body.contains("[网格 · 做多 (LONG)] (st_sol01)"));
    assert!(h_body.contains("双向持仓模式（Hedge Mode）"));

    let anomaly = crate::telegram::DualLegAnomalyAlert {
        strategy_id: "st_btc01".into(),
        symbol: "BTCUSDC".into(),
        strategy_type: crate::config::StrategyType::Grid,
        long_size: dec!(1.5),
        short_size: dec!(-0.5),
        timestamp: now,
    };
    let (a_title, a_body) = crate::telegram::format_dual_leg_anomaly_plain_parts(&anomaly);
    assert_eq!(a_title, "⚠️ 双向异常持仓｜BTCUSDC");
    assert!(a_body.contains("多头腿持仓：1.5｜空头腿持仓：-0.5"));
}

#[test]
fn martingale_round_trade_context_and_daily_snapshot_prefix_render_cleanly() {
    let now = DateTime::parse_from_rfc3339("2026-11-10T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let round = crate::telegram::MartingaleRoundNotification {
        strategy_id: "st_mg01".into(),
        symbol: "BTCUSDC".into(),
        strategy_name: Some("BTC <马丁>".into()),
        mode: TradingMode::Live,
        direction: GridDirection::Short,
        round_id: 4,
        outcome: crate::telegram::MartingaleRoundOutcome::TrailingTakeProfit,
        filled_safety_orders: 2,
        max_safety_orders: 5,
        net_pnl: dec!(18.75),
        duration_secs: 3725,
        auto_restart: true,
        timestamp: now,
    };
    let html = crate::telegram::format_martingale_round_message(&round);
    assert!(html.contains("<b>🎯 [马丁 · 做空] 轮次 #4 追踪止盈结清｜BTCUSDC｜实盘</b>"));
    assert!(html.contains("策略：BTC &lt;马丁&gt; (st_mg01)"));
    assert!(html.contains("成交安全单：2 / 5"));
    assert!(html.contains("本轮净盈亏：+18.7500 USDC"));
    assert!(html.contains("后续状态：自动准备下一轮"));

    // Trade notification: Grid stays unchanged while Martingale includes strategy + order role line.
    let trade = super::trade(crate::types::OrderSide::Buy);
    let stats = crate::types::HourlyTradeStats {
        window_start: now,
        window_end: now,
        buckets: Vec::new(),
        realized_pnl: Decimal::ZERO,
        pending_pnl_count: 0,
    };
    let grid_ctx =
        crate::telegram::TradeNotificationContext::for_trade(&trade, Some(&stats), now, 1)
            .with_direction(GridDirection::Long);
    let mg_ctx = crate::telegram::TradeNotificationContext::for_trade(&trade, Some(&stats), now, 1)
        .with_direction(GridDirection::Long)
        .with_strategy_context(
            crate::config::StrategyType::Martingale,
            Some("安全单 #2".into()),
        );
    let grid_msg = crate::telegram::format_trade_message(&trade, &grid_ctx);
    let mg_msg = crate::telegram::format_trade_message(&trade, &mg_ctx);
    assert!(!grid_msg.contains("订单角色："));
    assert!(!grid_msg.contains("[马丁"));
    assert!(mg_msg.contains("<b>🟢 [马丁 · 做多] BUY｜"));
    assert!(mg_msg.contains("\n订单角色：安全单 #2"));

    // Daily snapshot marks Martingale positions with [马丁] while Grid stays unmarked.
    let snap = crate::snapshots::DailySnapshot {
        date: "2026-11-10".into(),
        window_start: now - Duration::days(1),
        window_end: now,
        generated_at: now,
        accounts: Vec::new(),
        positions: vec![crate::snapshots::DailyPositionGroup {
            mode: TradingMode::Live,
            asset: "USDC".into(),
            count: 1,
            long: Some(Decimal::ZERO),
            short: Some(dec!(6450)),
            total: Some(dec!(6450)),
        }],
        pair_positions: vec![crate::snapshots::DailyPositionItem {
            strategy_id: Some("st_mg01".into()),
            strategy_type: Some(crate::config::StrategyType::Martingale),
            position_side: Some("SHORT".into()),
            symbol: "BTCUSDC".into(),
            mode: TradingMode::Live,
            direction: GridDirection::Short,
            status: crate::types::BotStatus::Running,
            size: dec!(-0.1),
            entry_price: dec!(65000),
            mark_price: Some(dec!(64500)),
            position_amount: Some(dec!(6450)),
            unrealized_pnl: Some(dec!(50)),
        }],
        trades: Vec::new(),
    };
    let daily_html = format_daily_snapshot_message(&snap);
    assert!(daily_html.contains("  - [马丁] BTCUSDC（空 0.1）：6450.00 USDC｜浮盈 +50.00 USDC"));

    // CTA Trend notification & [趋势] daily snapshot prefix
    let trend_note = crate::telegram::TrendTradeNotification {
        strategy_id: "st_tr01".into(),
        symbol: "ETHUSDC".into(),
        strategy_name: Some("ETH 唐奇安".into()),
        mode: TradingMode::Live,
        template_label: "唐奇安突破",
        signal_direction: GridDirection::Long,
        kind: crate::telegram::TrendEventKind::StopLoss,
        execution_price: dec!(2500),
        quantity: dec!(0.5),
        stop_loss_price: Some(dec!(2450)),
        net_pnl: Some(dec!(-25)),
        reason: "ATR 硬止损触发".into(),
        timestamp: now,
    };
    let trend_html = crate::telegram::format_trend_message(&trend_note);
    assert!(trend_html.contains("<b>🛑 [趋势 · 做多] ATR 硬止损触发｜ETHUSDC｜实盘</b>"));
    assert!(trend_html.contains("模板：唐奇安突破"));
    assert!(trend_html.contains("净盈亏：-25.0000 USDC"));

    let mut snap_trend = snap.clone();
    snap_trend.pair_positions[0].strategy_type = Some(crate::config::StrategyType::Trend);
    let trend_daily_html = format_daily_snapshot_message(&snap_trend);
    assert!(
        trend_daily_html.contains("  - [趋势] BTCUSDC（空 0.1）：6450.00 USDC｜浮盈 +50.00 USDC")
    );
}
