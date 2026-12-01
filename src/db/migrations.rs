use super::{
    config_runtime::{load_raw_config_value_on, save_pair_status_on, save_raw_config_value_on},
    hourly,
};
use crate::config::AppConfig;
use crate::types::{BotStatus, TradingMode};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use tracing::warn;

fn strip_legacy_testnet_flags(
    root: &mut serde_json::Map<String, serde_json::Value>,
) -> (bool, bool) {
    let mut retired = false;
    let mut paper_required = false;
    if let Some(exchange) = root
        .get_mut("exchange")
        .and_then(serde_json::Value::as_object_mut)
    {
        if let Some(flag) = exchange
            .remove("is_testnet")
            .and_then(|value| value.as_bool())
        {
            retired = true;
            paper_required |= flag;
        }
    }
    if let Some(pairs) = root
        .get_mut("pairs")
        .and_then(serde_json::Value::as_array_mut)
    {
        for pair in pairs.iter_mut() {
            let Some(pair) = pair.as_object_mut() else {
                continue;
            };
            let flag = pair
                .get_mut("exchange")
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|exchange| exchange.remove("is_testnet"))
                .and_then(|value| value.as_bool());
            retired |= flag.is_some();
            paper_required |= flag.unwrap_or(false);
        }
    }
    (retired, paper_required)
}

fn clear_testnet_credentials_and_collect_symbols(
    root: &mut serde_json::Map<String, serde_json::Value>,
) -> Vec<String> {
    if let Some(exchange) = root
        .get_mut("exchange")
        .and_then(serde_json::Value::as_object_mut)
    {
        exchange.remove("api_key");
        exchange.remove("api_secret");
    }
    let mut symbols = Vec::new();
    if let Some(pairs) = root
        .get_mut("pairs")
        .and_then(serde_json::Value::as_array_mut)
    {
        for pair in pairs {
            // Startup promotes the first pair's credentials to the global
            // exchange. No legacy override may restore live mode.
            if let Some(exchange) = pair
                .get_mut("exchange")
                .and_then(serde_json::Value::as_object_mut)
            {
                exchange.remove("api_key");
                exchange.remove("api_secret");
            }
            if let Some(symbol) = pair.get("symbol").and_then(serde_json::Value::as_str) {
                symbols.push(symbol.to_ascii_uppercase());
            }
        }
    }
    if let Some(strategies) = root
        .get_mut("strategies")
        .and_then(serde_json::Value::as_array_mut)
    {
        for entry in strategies.iter_mut() {
            if let Some(symbol) = entry.get("symbol").and_then(serde_json::Value::as_str) {
                symbols.push(symbol.to_ascii_uppercase());
            }
        }
    }
    if symbols.is_empty() {
        if let Some(symbol) = root
            .get("exchange")
            .and_then(|exchange| exchange.get("symbol"))
            .and_then(serde_json::Value::as_str)
        {
            symbols.push(symbol.to_ascii_uppercase());
        }
    }
    symbols
}

/// Testnet trading was removed. Credentials now select one global mode, so any
/// saved testnet strategy moves all configured strategies to paused paper mode.
/// Keep non-testnet recovery state intact for an operator to review.
fn retire_legacy_testnet_config(conn: &Connection) -> Result<()> {
    let Some(mut config) = load_raw_config_value_on(conn)? else {
        return Ok(());
    };
    let Some(root) = config.as_object_mut() else {
        return Ok(());
    };
    let (retired, paper_required) = strip_legacy_testnet_flags(root);
    if !retired {
        return Ok(());
    }
    let mut symbols = if paper_required {
        clear_testnet_credentials_and_collect_symbols(root)
    } else {
        Vec::new()
    };
    save_raw_config_value_on(conn, &config)?;
    symbols.sort();
    symbols.dedup();
    if symbols.is_empty() {
        return Ok(());
    }
    for symbol in &symbols {
        save_pair_status_on(conn, symbol, TradingMode::Paper, BotStatus::Paused)?;
    }
    warn!(
        "Retired testnet configuration now uses paper mode and stays paused until resumed: {}",
        symbols.join(", ")
    );
    Ok(())
}

fn extract_legacy_dry_run_intents(
    root: &mut serde_json::Map<String, serde_json::Value>,
) -> Option<(bool, HashMap<String, bool>)> {
    let mut removed = false;
    let global_intent = root
        .get_mut("exchange")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|exchange| {
            let value = exchange.remove("dry_run");
            removed |= value.is_some();
            value
        })
        .and_then(|value| value.as_bool());
    // Older configs defaulted both fields to paper when omitted.
    let default_intent = global_intent.unwrap_or(true);
    let mut pair_intents = HashMap::new();
    if let Some(pairs) = root
        .get_mut("pairs")
        .and_then(serde_json::Value::as_array_mut)
    {
        for pair in pairs {
            let symbol = pair
                .get("symbol")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            let intent = pair
                .get_mut("exchange")
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|exchange| {
                    let value = exchange.remove("dry_run");
                    removed |= value.is_some();
                    value
                })
                .and_then(|value| value.as_bool());
            if let Some(symbol) = symbol {
                pair_intents.insert(symbol, intent.unwrap_or(default_intent));
            }
        }
    }
    removed.then_some((default_intent, pair_intents))
}

/// Run mode used to be stored per pair. A saved paper-mode configuration could
/// still carry API credentials, which now select live mode. Force that derived
/// live scope to start paused and drop the retired flag so an operator's later
/// resume is not undone on the next restart.
fn retire_legacy_dry_run_intent(conn: &Connection) -> Result<()> {
    let Some(mut config) = load_raw_config_value_on(conn)? else {
        return Ok(());
    };
    let Some(root) = config.as_object_mut() else {
        return Ok(());
    };
    let Some((default_intent, pair_intents)) = extract_legacy_dry_run_intents(root) else {
        return Ok(());
    };
    let mut app: AppConfig = serde_json::from_value(config.clone())?;
    // Match the promotion performed by AppConfig::ensure_pair_list at startup.
    app.ensure_pair_list()?;
    let live_symbols: Vec<String> = app
        .strategy_configs()?
        .into_iter()
        .filter(|strategy| {
            strategy.exchange.trading_mode() == TradingMode::Live
                && pair_intents
                    .get(&strategy.exchange.symbol)
                    .copied()
                    .unwrap_or(default_intent)
        })
        .map(|strategy| strategy.exchange.symbol)
        .collect();
    // Persist the pause before consuming the legacy flag: a crash in between
    // re-applies the safe pause, never an automatic live resume.
    for symbol in &live_symbols {
        save_pair_status_on(conn, symbol, TradingMode::Live, BotStatus::Paused)?;
    }
    save_raw_config_value_on(conn, &config)?;
    if !live_symbols.is_empty() {
        warn!(
            "Legacy paper configuration had API credentials; now live and paused until resumed: {}",
            live_symbols.join(", ")
        );
    }
    Ok(())
}

/// Drop the state of the retired testnet mode. Those orders can never be
/// reconciled against mainnet, so keeping their runtime rows would only leave
/// unreachable intent guards; trade history is kept and reads back as `UNKNOWN`.
fn retire_legacy_testnet_rows(conn: &Connection) -> Result<()> {
    conn.execute(
        "UPDATE trades SET mode = 'UNKNOWN' WHERE mode = 'TESTNET'",
        [],
    )?;
    for table in [
        "pair_runtime",
        "pair_execution_guard",
        "pair_intents",
        "remainder_plans",
        "cleared_trade_ids",
        "cleared_pair_openings",
        "execution_frontiers",
        "scoped_grid_stats",
    ] {
        conn.execute(&format!("DELETE FROM {table} WHERE mode = 'TESTNET'"), [])?;
    }
    Ok(())
}

pub(super) fn has_legacy_paper_history_on(conn: &Connection, symbol: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM trades WHERE symbol = ?1 AND mode IN ('PAPER', 'UNKNOWN')) \
             OR EXISTS(SELECT 1 FROM execution_frontiers WHERE symbol = ?1 AND mode IN ('PAPER', 'UNKNOWN')) \
             OR EXISTS(SELECT 1 FROM cleared_pair_openings WHERE symbol = ?1 AND mode IN ('PAPER', 'UNKNOWN'))",
        )?
        .query_row(params![symbol], |row| row.get(0))?)
}

fn remove_legacy_admin_auth(conn: &Connection) -> Result<()> {
    let has_legacy_admin_auth: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'admin_auth')",
        [],
        |row| row.get(0),
    )?;
    if has_legacy_admin_auth {
        conn.execute_batch(
            "PRAGMA secure_delete = ON;
             DROP TABLE admin_auth;
             VACUUM;
             PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .context("Failed to remove the legacy administrator password from SQLite")?;
        warn!(
            "Removed the legacy administrator password from SQLite; \
             set ADMIN_PASSWORD or --admin-password to require console authentication"
        );
    }
    Ok(())
}

fn migrate_identity_observations_on(tx: &Connection) -> Result<()> {
    let has_observed_client_id: i64 = tx.query_row(
        "SELECT count(*) FROM pragma_table_info('order_identity_observations') WHERE name = 'observed_client_order_id'",
        [],
        |row| row.get(0),
    )?;
    if has_observed_client_id == 0 {
        tx.execute_batch(
            "CREATE TABLE order_identity_observations_new (
                account_key BLOB NOT NULL, client_order_id TEXT NOT NULL, expected_symbol TEXT NOT NULL,
                observed_client_order_id TEXT NOT NULL, observed_symbol TEXT NOT NULL,
                observed_side TEXT NOT NULL, observed_order_id INTEGER NOT NULL,
                expected_json TEXT NOT NULL, observed_json TEXT NOT NULL,
                PRIMARY KEY (account_key, client_order_id, expected_symbol, observed_client_order_id, observed_symbol, observed_side, observed_order_id)
            );
            INSERT INTO order_identity_observations_new
                (account_key, client_order_id, expected_symbol, observed_client_order_id, observed_symbol, observed_side, observed_order_id, expected_json, observed_json)
            SELECT account_key, client_order_id, expected_symbol,
                json_extract(observed_json, '$.client_order_id'), observed_symbol,
                json_extract(observed_json, '$.side'), observed_order_id, expected_json, observed_json
            FROM order_identity_observations;
            DROP TABLE order_identity_observations;
            ALTER TABLE order_identity_observations_new RENAME TO order_identity_observations;",
        )?;
    }
    Ok(())
}

fn migrate_initial_responses_and_disagreements_on(tx: &Connection) -> Result<()> {
    migrate_initial_order_responses_on(tx)?;
    migrate_terminal_disagreements_on(tx)
}

fn migrate_initial_order_responses_on(tx: &Connection) -> Result<()> {
    // Older versions deduplicated by response content. Preserve the order
    // of surviving rows; observations already discarded cannot be restored.
    let has_observation_id: i64 = tx.query_row(
        "SELECT count(*) FROM pragma_table_info('initial_order_responses') WHERE name = 'observation_id'",
        [],
        |row| row.get(0),
    )?;
    if has_observation_id == 0 {
        tx.execute_batch(
            "CREATE TABLE initial_order_responses_new (
                account_key BLOB NOT NULL, expected_symbol TEXT NOT NULL, client_order_id TEXT NOT NULL,
                observed_client_order_id TEXT NOT NULL, observed_symbol TEXT NOT NULL,
                observed_side TEXT NOT NULL, observed_order_id INTEGER NOT NULL,
                response_json TEXT NOT NULL, observation_id TEXT NOT NULL UNIQUE
            );
            INSERT INTO initial_order_responses_new
                (account_key, expected_symbol, client_order_id, observed_client_order_id,
                 observed_symbol, observed_side, observed_order_id, response_json, observation_id)
            SELECT account_key, expected_symbol, client_order_id, observed_client_order_id,
                observed_symbol, observed_side, observed_order_id, response_json, 'legacy:' || rowid
            FROM initial_order_responses ORDER BY rowid;
            DROP TABLE initial_order_responses;
            ALTER TABLE initial_order_responses_new RENAME TO initial_order_responses;",
        )?;
    }
    let has_batch_id: i64 = tx.query_row(
        "SELECT count(*) FROM pragma_table_info('initial_order_responses') WHERE name = 'batch_id'",
        [],
        |row| row.get(0),
    )?;
    if has_batch_id == 0 {
        tx.execute_batch(
            "ALTER TABLE initial_order_responses ADD COLUMN batch_id TEXT NOT NULL DEFAULT 'legacy';",
        )?;
    }
    Ok(())
}

fn migrate_terminal_disagreements_on(tx: &Connection) -> Result<()> {
    let terminal_key_columns: i64 = tx.query_row(
        "SELECT count(*) FROM pragma_table_info('terminal_order_disagreements') WHERE pk > 0",
        [],
        |row| row.get(0),
    )?;
    if terminal_key_columns == 3 {
        tx.execute_batch(
            "CREATE TABLE terminal_order_disagreements_new (
                account_key BLOB NOT NULL, expected_symbol TEXT NOT NULL, client_order_id TEXT NOT NULL,
                first_json TEXT NOT NULL, conflicting_json TEXT NOT NULL,
                PRIMARY KEY (account_key, expected_symbol, client_order_id, first_json, conflicting_json)
            );
            INSERT INTO terminal_order_disagreements_new
                (account_key, expected_symbol, client_order_id, first_json, conflicting_json)
            SELECT account_key, expected_symbol, client_order_id, first_json, conflicting_json
            FROM terminal_order_disagreements;
            DROP TABLE terminal_order_disagreements;
            ALTER TABLE terminal_order_disagreements_new RENAME TO terminal_order_disagreements;",
        )?;
    }
    Ok(())
}

fn migrate_trades_columns_and_scope_index(conn: &Connection) -> Result<()> {
    let has_pnl_verified: i64 = conn.query_row(
        "SELECT count(*) FROM pragma_table_info('trades') WHERE name = 'pnl_verified';",
        [],
        |row| row.get(0),
    )?;
    if has_pnl_verified == 0 {
        conn.execute(
            "ALTER TABLE trades ADD COLUMN pnl_verified INTEGER NOT NULL DEFAULT 0;",
            [],
        )?;
    }
    let has_mode: i64 = conn.query_row(
        "SELECT count(*) FROM pragma_table_info('trades') WHERE name = 'mode';",
        [],
        |row| row.get(0),
    )?;
    if has_mode == 0 {
        conn.execute(
            "ALTER TABLE trades ADD COLUMN mode TEXT NOT NULL DEFAULT 'UNKNOWN';",
            [],
        )?;
    }
    let has_commission_asset: i64 = conn.query_row(
        "SELECT count(*) FROM pragma_table_info('trades') WHERE name = 'commission_asset';",
        [],
        |row| row.get(0),
    )?;
    if has_commission_asset == 0 {
        conn.execute("ALTER TABLE trades ADD COLUMN commission_asset TEXT;", [])?;
    }
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_trades_scope ON trades (symbol, mode, timestamp DESC);",
        [],
    )?;
    Ok(())
}

fn parse_legacy_timestamp(row: &rusqlite::Row<'_>, index: usize) -> Result<DateTime<Utc>> {
    if let Ok(dt) = row.get::<_, DateTime<Utc>>(index) {
        return Ok(dt);
    }
    let mut raw: String = row.get(index)?;
    if raw.as_bytes().get(10) == Some(&b' ') {
        raw.replace_range(10..11, "T");
    }
    DateTime::parse_from_rfc3339(&raw)
        .map(|dt| dt.with_timezone(&Utc))
        .with_context(|| format!("Invalid SQLite timestamp {raw:?}"))
}

fn normalize_legacy_timestamps_on(tx: &Connection) -> Result<()> {
    const FILTER: &str =
        "length(timestamp) != 30 OR substr(timestamp, 30, 1) != 'Z' OR substr(timestamp, 11, 1) != 'T'";
    let trade_updates = {
        let mut stmt = tx.prepare(&format!(
            "SELECT rowid, timestamp FROM trades WHERE {FILTER}"
        ))?;
        let mut rows = stmt.query([])?;
        let mut updates = Vec::new();
        while let Some(row) = rows.next()? {
            let canonical = super::format_sqlite_timestamp(parse_legacy_timestamp(row, 1)?);
            updates.push((row.get::<_, i64>(0)?, canonical));
        }
        updates
    };
    if !trade_updates.is_empty() {
        let mut update = tx.prepare("UPDATE trades SET timestamp = ?1 WHERE rowid = ?2")?;
        for (rowid, ts) in trade_updates {
            update.execute(params![ts, rowid])?;
        }
    }
    let frontier_updates = {
        let sql = format!("SELECT symbol, mode, timestamp FROM execution_frontiers WHERE {FILTER}");
        let mut stmt = tx.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        let mut updates = Vec::new();
        while let Some(row) = rows.next()? {
            let canonical = super::format_sqlite_timestamp(parse_legacy_timestamp(row, 2)?);
            updates.push((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                canonical,
            ));
        }
        updates
    };
    if !frontier_updates.is_empty() {
        let sql = "UPDATE execution_frontiers SET timestamp = ?1 WHERE symbol = ?2 AND mode = ?3";
        let mut update = tx.prepare(sql)?;
        for (symbol, mode, ts) in frontier_updates {
            update.execute(params![ts, symbol, mode])?;
        }
    }
    Ok(())
}

fn finalize_legacy_retirements_and_rollups(conn: &mut Connection) -> Result<()> {
    let tx = super::immediate_tx(conn)?;
    retire_legacy_testnet_config(&tx)?;
    retire_legacy_dry_run_intent(&tx)?;
    // Partial indexes keep normal inserts free while turning startup legacy scans into O(1) lookups.
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_trades_legacy_testnet ON trades (mode) WHERE mode = 'TESTNET';
         CREATE INDEX IF NOT EXISTS idx_trades_legacy_timestamp ON trades (timestamp) WHERE length(timestamp) != 30 OR substr(timestamp, 30, 1) != 'Z' OR substr(timestamp, 11, 1) != 'T';",
    )?;
    retire_legacy_testnet_rows(&tx)?;
    normalize_legacy_timestamps_on(&tx)?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_trades_symbol;
         DROP INDEX IF EXISTS idx_trades_client_order_id;
         DROP INDEX IF EXISTS idx_pair_intents_scope;
         CREATE INDEX IF NOT EXISTS idx_trades_unverified_scope ON trades (symbol, mode, timestamp DESC) WHERE pnl_verified = 0;
         CREATE INDEX IF NOT EXISTS idx_trades_unverified_strategy_scope ON trades (strategy_id, mode, timestamp DESC) WHERE pnl_verified = 0;
         CREATE INDEX IF NOT EXISTS idx_trades_client_order_mode ON trades (client_order_id, mode, timestamp DESC);
         CREATE INDEX IF NOT EXISTS idx_pair_intents_scope_created ON pair_intents (symbol, mode, created_at);
         CREATE INDEX IF NOT EXISTS idx_remainder_plans_inactive_scope ON remainder_plans (symbol, mode) WHERE active = 0;
         CREATE INDEX IF NOT EXISTS idx_auth_sessions_created_at ON auth_sessions (created_at);
         CREATE INDEX IF NOT EXISTS idx_order_identity_observations_scope ON order_identity_observations (account_key, expected_symbol, client_order_id);
         CREATE INDEX IF NOT EXISTS idx_initial_order_responses_order ON initial_order_responses (account_key, expected_symbol, client_order_id);
         CREATE INDEX IF NOT EXISTS idx_initial_order_responses_batch ON initial_order_responses (account_key, expected_symbol, batch_id);
         CREATE INDEX IF NOT EXISTS idx_initial_order_responses_snapshot_scope ON initial_order_responses (account_key, expected_symbol) WHERE batch_id GLOB 'snapshot:*';",
    )?;
    hourly::migrate_on(&tx)?;
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_trade_hourly_rollups_hour ON trade_hourly_rollups (hour);",
    )?;
    tx.commit()?;
    Ok(())
}

fn has_column_on(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let sql = format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1)");
    Ok(conn.query_row(&sql, params![column], |row| row.get(0))?)
}

fn build_symbol_strategy_map(conn: &Connection) -> HashMap<String, (String, &'static str)> {
    let mut map = HashMap::new();
    if let Ok(Some(app)) = super::config_runtime::load_config_on(conn) {
        if let Ok(resolved) = app.strategy_configs() {
            for cfg in resolved {
                let sym = cfg.exchange.symbol.to_ascii_uppercase();
                let id = cfg.resolved_strategy_id();
                let leg = cfg.grid.direction.leg_str();
                map.entry(sym).or_insert((id, leg));
            }
            return map;
        }
    }
    if let Ok(Some(raw)) = load_raw_config_value_on(conn) {
        if let Some(strategies) = raw.get("strategies").and_then(serde_json::Value::as_array) {
            for entry in strategies {
                let Some(symbol) = entry.get("symbol").and_then(serde_json::Value::as_str) else {
                    continue;
                };
                let Some(id) = entry.get("id").and_then(serde_json::Value::as_str) else {
                    continue;
                };
                let leg = match entry
                    .get("strategy")
                    .and_then(|s| s.get("direction"))
                    .and_then(serde_json::Value::as_str)
                {
                    Some("SHORT") => "SHORT",
                    _ => "LONG",
                };
                map.entry(symbol.to_ascii_uppercase())
                    .or_insert((id.to_owned(), leg));
            }
        }
    }
    map
}

fn resolve_strategy_leg(
    map: &HashMap<String, (String, &'static str)>,
    symbol: &str,
) -> (String, &'static str) {
    let upper = symbol.trim().to_ascii_uppercase();
    if let Some((id, leg)) = map.get(&upper) {
        return (id.clone(), *leg);
    }
    (
        crate::config::legacy_grid_strategy_id(&upper, crate::types::GridDirection::Long),
        "LONG",
    )
}

fn backfill_symbol_strategy_column(
    tx: &Connection,
    table: &str,
    symbol_col: &str,
    map: &HashMap<String, (String, &'static str)>,
    also_type_and_leg: bool,
) -> Result<()> {
    let symbols: Vec<String> = {
        let sql = format!(
            "SELECT DISTINCT {symbol_col} FROM {table} WHERE strategy_id IS NULL OR strategy_id = ''"
        );
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if symbols.is_empty() {
        return Ok(());
    }
    if also_type_and_leg {
        let sql = format!(
            "UPDATE {table} SET strategy_id = ?1, strategy_type = COALESCE(NULLIF(strategy_type, ''), 'grid'), position_side = COALESCE(NULLIF(position_side, ''), ?2) WHERE {symbol_col} = ?3 AND (strategy_id IS NULL OR strategy_id = '')"
        );
        let mut update = tx.prepare(&sql)?;
        for symbol in symbols {
            let (id, leg) = resolve_strategy_leg(map, &symbol);
            update.execute(params![id, leg, symbol])?;
        }
    } else {
        let sql = format!(
            "UPDATE {table} SET strategy_id = ?1 WHERE {symbol_col} = ?2 AND (strategy_id IS NULL OR strategy_id = '')"
        );
        let mut update = tx.prepare(&sql)?;
        for symbol in symbols {
            let (id, _) = resolve_strategy_leg(map, &symbol);
            update.execute(params![id, symbol])?;
        }
    }
    Ok(())
}

fn migrate_pk_table_with_strategy_id(
    tx: &Connection,
    table: &str,
    create_new_sql: &str,
    insert_new_sql: &str,
    index_sql: &str,
    map: &HashMap<String, (String, &'static str)>,
) -> Result<()> {
    if !has_column_on(tx, table, "strategy_id")? {
        tx.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _legacy_strategy_map (symbol TEXT PRIMARY KEY, strategy_id TEXT NOT NULL);",
        )?;
        let symbols: Vec<String> = {
            let mut stmt = tx.prepare(&format!("SELECT DISTINCT symbol FROM {table}"))?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if !symbols.is_empty() {
            let mut insert_map = tx.prepare(
                "INSERT OR REPLACE INTO temp._legacy_strategy_map (symbol, strategy_id) VALUES (?1, ?2)",
            )?;
            for symbol in symbols {
                let (id, _) = resolve_strategy_leg(map, &symbol);
                insert_map.execute(params![symbol, id])?;
            }
        }
        tx.execute_batch(create_new_sql)?;
        tx.execute_batch(insert_new_sql)?;
        tx.execute_batch(&format!(
            "DROP TABLE {table}; ALTER TABLE {table}_new RENAME TO {table};"
        ))?;
    }
    tx.execute_batch(index_sql)?;
    backfill_symbol_strategy_column(tx, table, "symbol", map, false)
}

fn migrate_multi_strategy_schema_on(conn: &mut Connection) -> Result<()> {
    let map = build_symbol_strategy_map(conn);
    let tx = super::immediate_tx(conn)?;

    // 1. Add strategy columns to additive tables.
    if !has_column_on(&tx, "trades", "strategy_id")? {
        tx.execute_batch("ALTER TABLE trades ADD COLUMN strategy_id TEXT;")?;
    }
    if !has_column_on(&tx, "trades", "strategy_type")? {
        tx.execute_batch("ALTER TABLE trades ADD COLUMN strategy_type TEXT;")?;
    }
    if !has_column_on(&tx, "trades", "position_side")? {
        tx.execute_batch("ALTER TABLE trades ADD COLUMN position_side TEXT;")?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_trades_strategy_mode_ts ON trades (strategy_id, mode, timestamp DESC);",
    )?;
    backfill_symbol_strategy_column(&tx, "trades", "symbol", &map, true)?;

    if !has_column_on(&tx, "managed_orders", "strategy_id")? {
        tx.execute_batch("ALTER TABLE managed_orders ADD COLUMN strategy_id TEXT;")?;
    }
    if !has_column_on(&tx, "managed_orders", "position_side")? {
        tx.execute_batch("ALTER TABLE managed_orders ADD COLUMN position_side TEXT;")?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_managed_orders_strategy ON managed_orders (strategy_id, symbol);",
    )?;
    {
        let symbols: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT symbol FROM managed_orders WHERE strategy_id IS NULL OR strategy_id = ''",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if !symbols.is_empty() {
            let mut update = tx.prepare(
                "UPDATE managed_orders SET strategy_id = ?1, position_side = COALESCE(NULLIF(position_side, ''), ?2) WHERE symbol = ?3 AND (strategy_id IS NULL OR strategy_id = '')",
            )?;
            for symbol in symbols {
                let (id, leg) = resolve_strategy_leg(&map, &symbol);
                update.execute(params![id, leg, symbol])?;
            }
        }
    }

    if !has_column_on(&tx, "pair_intents", "strategy_id")? {
        tx.execute_batch(
            "ALTER TABLE pair_intents ADD COLUMN strategy_id TEXT NOT NULL DEFAULT '';",
        )?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_pair_intents_strategy_mode_created ON pair_intents (strategy_id, mode, created_at);",
    )?;
    backfill_symbol_strategy_column(&tx, "pair_intents", "symbol", &map, false)?;

    let remainder_upgraded = !has_column_on(&tx, "remainder_plans", "strategy_id")?;
    if remainder_upgraded {
        tx.execute_batch(
            "ALTER TABLE remainder_plans ADD COLUMN strategy_id TEXT NOT NULL DEFAULT '';",
        )?;
    }
    backfill_symbol_strategy_column(&tx, "remainder_plans", "symbol", &map, false)?;
    if remainder_upgraded {
        tx.execute_batch("DROP INDEX IF EXISTS idx_active_remainder_plan;")?;
    }
    tx.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_active_remainder_plan ON remainder_plans (strategy_id, mode) WHERE active = 1;",
    )?;

    for table in [
        "order_identity_observations",
        "initial_order_responses",
        "terminal_order_disagreements",
    ] {
        if !has_column_on(&tx, table, "strategy_id")? {
            tx.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN strategy_id TEXT NOT NULL DEFAULT '';"
            ))?;
        }
        backfill_symbol_strategy_column(&tx, table, "expected_symbol", &map, false)?;
    }

    // 2. Rebuild primary-key tables when upgrading from legacy symbol-keyed schemas.
    migrate_pk_table_with_strategy_id(
        &tx,
        "pair_runtime",
        "CREATE TABLE pair_runtime_new (strategy_id TEXT NOT NULL DEFAULT '', symbol TEXT NOT NULL, mode TEXT NOT NULL, status TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (strategy_id, mode));",
        "INSERT INTO pair_runtime_new (strategy_id, symbol, mode, status, updated_at) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.mode, t.status, t.updated_at FROM pair_runtime t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_pair_runtime_symbol_mode ON pair_runtime (symbol, mode);",
        &map,
    )?;

    migrate_pk_table_with_strategy_id(
        &tx,
        "pair_execution_guard",
        "CREATE TABLE pair_execution_guard_new (strategy_id TEXT NOT NULL DEFAULT '', symbol TEXT NOT NULL, mode TEXT NOT NULL, dirty INTEGER NOT NULL, PRIMARY KEY (strategy_id, mode));",
        "INSERT INTO pair_execution_guard_new (strategy_id, symbol, mode, dirty) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.mode, t.dirty FROM pair_execution_guard t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_pair_execution_guard_symbol_mode ON pair_execution_guard (symbol, mode);",
        &map,
    )?;

    migrate_pk_table_with_strategy_id(
        &tx,
        "paper_accounts",
        "CREATE TABLE paper_accounts_new (strategy_id TEXT NOT NULL DEFAULT '' PRIMARY KEY, symbol TEXT NOT NULL, position_json TEXT NOT NULL, account_json TEXT NOT NULL);",
        "INSERT INTO paper_accounts_new (strategy_id, symbol, position_json, account_json) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.position_json, t.account_json FROM paper_accounts t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_paper_accounts_symbol ON paper_accounts (symbol);",
        &map,
    )?;

    migrate_pk_table_with_strategy_id(
        &tx,
        "scoped_grid_stats",
        "CREATE TABLE scoped_grid_stats_new (strategy_id TEXT NOT NULL DEFAULT '', symbol TEXT NOT NULL, mode TEXT NOT NULL, total_trades INTEGER NOT NULL, completed_cycles INTEGER NOT NULL, total_realized_profit TEXT NOT NULL, total_volume_usdc TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (strategy_id, mode));",
        "INSERT INTO scoped_grid_stats_new (strategy_id, symbol, mode, total_trades, completed_cycles, total_realized_profit, total_volume_usdc, updated_at) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.mode, t.total_trades, t.completed_cycles, t.total_realized_profit, t.total_volume_usdc, t.updated_at FROM scoped_grid_stats t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_scoped_grid_stats_symbol_mode ON scoped_grid_stats (symbol, mode);",
        &map,
    )?;

    migrate_pk_table_with_strategy_id(
        &tx,
        "execution_frontiers",
        "CREATE TABLE execution_frontiers_new (strategy_id TEXT NOT NULL DEFAULT '', symbol TEXT NOT NULL, mode TEXT NOT NULL, side TEXT NOT NULL, price TEXT NOT NULL, timestamp TEXT NOT NULL, PRIMARY KEY (strategy_id, mode));",
        "INSERT INTO execution_frontiers_new (strategy_id, symbol, mode, side, price, timestamp) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.mode, t.side, t.price, t.timestamp FROM execution_frontiers t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_execution_frontiers_symbol_mode ON execution_frontiers (symbol, mode);",
        &map,
    )?;

    migrate_pk_table_with_strategy_id(
        &tx,
        "cleared_pair_openings",
        "CREATE TABLE cleared_pair_openings_new (strategy_id TEXT NOT NULL DEFAULT '', symbol TEXT NOT NULL, mode TEXT NOT NULL, client_order_id TEXT NOT NULL, side TEXT NOT NULL, price TEXT NOT NULL, quantity TEXT NOT NULL, PRIMARY KEY (strategy_id, mode, client_order_id));",
        "INSERT INTO cleared_pair_openings_new (strategy_id, symbol, mode, client_order_id, side, price, quantity) SELECT COALESCE(m.strategy_id, 'grid_' || lower(t.symbol) || '_long'), t.symbol, t.mode, t.client_order_id, t.side, t.price, t.quantity FROM cleared_pair_openings t LEFT JOIN temp._legacy_strategy_map m ON m.symbol = t.symbol;",
        "CREATE INDEX IF NOT EXISTS idx_cleared_pair_openings_symbol_mode ON cleared_pair_openings (symbol, mode);",
        &map,
    )?;

    tx.execute_batch("DROP TABLE IF EXISTS temp._legacy_strategy_map;")?;

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS strategy_runtime_state (
            strategy_id TEXT NOT NULL,
            mode TEXT NOT NULL,
            strategy_type TEXT NOT NULL,
            state_json TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (strategy_id, mode)
        );",
    )?;

    tx.commit()?;
    Ok(())
}

const CURRENT_SCHEMA_VERSION: i32 = 14;

pub(super) fn run_schema_migrations(conn: &mut Connection) -> Result<()> {
    let user_version: i32 = conn
        .query_row("PRAGMA user_version;", [], |row| row.get(0))
        .unwrap_or(0);
    if user_version > CURRENT_SCHEMA_VERSION {
        tracing::warn!(
            db_version = user_version,
            app_version = CURRENT_SCHEMA_VERSION,
            "SQLite schema version is newer than this binary; running compatibility checks"
        );
    }
    remove_legacy_admin_auth(conn)?;
    {
        // Rebuild old evidence keys atomically, retaining identities in the stored JSON.
        let tx = super::immediate_tx(conn)?;
        migrate_identity_observations_on(&tx)?;
        migrate_initial_responses_and_disagreements_on(&tx)?;
        tx.commit()?;
    }
    {
        let tx = super::immediate_tx(conn)?;
        migrate_trades_columns_and_scope_index(&tx)?;
        tx.commit()?;
    }
    migrate_multi_strategy_schema_on(conn)?;
    finalize_legacy_retirements_and_rollups(conn)?;
    if user_version < CURRENT_SCHEMA_VERSION {
        conn.execute_batch(&format!("PRAGMA user_version = {CURRENT_SCHEMA_VERSION};"))?;
    }
    Ok(())
}
