mod common;

use serde_json::Value;
use std::path::PathBuf;
use std::process::{Command, Output};

struct Fixture {
    _directory: common::TempTestDir,
    csv: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let directory = common::TempTestDir::new("backtest-cli");
        let csv = directory.path().join("prices.csv");
        std::fs::write(&csv, "time_ms,price\n0,101\n60000,100\n120000,101\n").unwrap();
        Self {
            _directory: directory,
            csv,
        }
    }

    fn replay(&self, extra: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_binance-grid-bot"))
            .args(["backtest", "--csv"])
            .arg(&self.csv)
            .args([
                "--grid-interval",
                "1",
                "--amount",
                "100",
                "--buy-window",
                "1",
                "--sell-window",
                "1",
                "--step-size",
                "1",
                "--min-qty",
                "1",
                "--maker-fee",
                "0",
                "--json",
            ])
            .args(extra)
            .env("RUST_LOG", "binance_grid_bot=warn")
            .output()
            .unwrap()
    }
}

#[test]
fn replay_json_remains_machine_readable_when_exit_quantity_is_unplaceable() {
    let fixture = Fixture::new();
    let output = fixture.replay(&[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["fills"], 1);
    assert_eq!(report["sells"], 0);
    assert_eq!(report["final_position"], "1");
    assert_eq!(report["realized_pnl"], "0");
    assert_eq!(report["unrealized_pnl"], "1");
}

#[test]
fn replay_rejects_invalid_caps_and_price_bounds_instead_of_silently_ignoring_them() {
    let fixture = Fixture::new();
    for extra in [
        vec!["--max-position", "0"],
        vec!["--max-position=-1"],
        vec!["--min-price", "110", "--max-price", "90"],
        vec!["--min-price", "0"],
    ] {
        let output = fixture.replay(&extra);
        assert!(
            !output.status.success(),
            "accepted invalid arguments {extra:?}"
        );
        assert!(serde_json::from_slice::<Value>(&output.stdout).is_err());
    }
}

#[test]
fn replay_supports_martingale_and_trend_cli_strategies_with_json() {
    let fixture = Fixture::new();

    let mg_out = Command::new(env!("CARGO_BIN_EXE_binance-grid-bot"))
        .args(["backtest", "--strategy", "martingale", "--csv"])
        .arg(&fixture.csv)
        .args([
            "--step-size",
            "1",
            "--min-qty",
            "1",
            "--maker-fee",
            "0",
            "--taker-fee",
            "0",
            "--slippage-bps",
            "0",
            "--json",
        ])
        .env("RUST_LOG", "binance_grid_bot=warn")
        .output()
        .unwrap();
    assert!(
        mg_out.status.success(),
        "{}",
        String::from_utf8_lossy(&mg_out.stderr)
    );
    let mg_report: Value = serde_json::from_slice(&mg_out.stdout).unwrap();
    assert!(mg_report["candles"].as_u64().unwrap() >= 3);
    assert!(mg_report["buy_hold_return_pct"].is_string());

    let trend_out = Command::new(env!("CARGO_BIN_EXE_binance-grid-bot"))
        .args([
            "backtest",
            "--strategy",
            "trend",
            "--direction",
            "both",
            "--interval",
            "1m",
            "--csv",
        ])
        .arg(&fixture.csv)
        .args([
            "--step-size",
            "1",
            "--min-qty",
            "1",
            "--maker-fee",
            "0",
            "--taker-fee",
            "0",
            "--slippage-bps",
            "0",
            "--json",
        ])
        .env("RUST_LOG", "binance_grid_bot=warn")
        .output()
        .unwrap();
    assert!(
        trend_out.status.success(),
        "{}",
        String::from_utf8_lossy(&trend_out.stderr)
    );
    let trend_report: Value = serde_json::from_slice(&trend_out.stdout).unwrap();
    assert!(trend_report["candles"].as_u64().unwrap() >= 3);
}
