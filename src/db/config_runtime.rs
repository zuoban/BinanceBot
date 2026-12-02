use super::Database;
use crate::config::{AppConfig, StrategyInstanceConfig, StrategyType};
use crate::sync_ext::MutexUnpoisonedExt;
use crate::types::{BotStatus, TradingMode};
use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use tracing::warn;

pub(super) fn resolve_strategy_id_for_symbol_on(conn: &Connection, symbol: &str) -> String {
    if let Ok(Some(app)) = load_config_on(conn) {
        if let Some(found) = app
            .strategies
            .iter()
            .find(|entry| entry.symbol.eq_ignore_ascii_case(symbol))
        {
            return found.id.clone();
        }
        if let Some(pair) = app
            .pairs
            .iter()
            .find(|pair| pair.symbol.eq_ignore_ascii_case(symbol))
        {
            let dir = pair.grid.map_or(app.grid.direction, |g| g.direction);
            return crate::config::legacy_grid_strategy_id(&pair.symbol, dir);
        }
        if app.exchange.symbol.eq_ignore_ascii_case(symbol) {
            return app.resolved_strategy_id();
        }
    }
    crate::config::legacy_grid_strategy_id(symbol, crate::types::GridDirection::Long)
}

impl Database {
    pub(crate) fn load_bot_status(&self) -> Result<Option<BotStatus>> {
        let conn = self.lock_read_connection("load_bot_status");
        let value: Option<String> = conn
            .prepare_cached("SELECT status FROM bot_runtime WHERE id = 1;")?
            .query_row([], |row| row.get(0))
            .optional()?;
        value.as_deref().map(BotStatus::from_db).transpose()
    }

    #[cfg(test)]
    pub(crate) fn save_bot_status(&self, status: BotStatus) -> Result<()> {
        save_bot_status_on(&self.lock_connection("save_bot_status"), status)
    }

    pub fn load_strategy_status(
        &self,
        strategy_id: &str,
        symbol: &str,
        mode: TradingMode,
    ) -> Result<Option<BotStatus>> {
        let value: Option<String> = {
            let conn = self.lock_read_connection("load_strategy_status");
            let mut stmt = conn.prepare_cached(
                "SELECT status FROM pair_runtime WHERE strategy_id = ?1 AND mode = ?2",
            )?;
            stmt.query_row(params![strategy_id, mode.as_str()], |row| row.get(0))
                .optional()?
        };
        if let Some(value) = value {
            let raw = value
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(&value);
            return Ok(Some(BotStatus::from_db(raw)?));
        }
        // Only the former single strategy inherits the legacy global status.
        if let Some(config) = self.load_config()? {
            if config.exchange.symbol == symbol
                && config.exchange.trading_mode() == mode
                && config.resolved_strategy_id() == strategy_id
            {
                return self.load_bot_status();
            }
        }
        Ok(None)
    }

    pub fn load_pair_status(&self, symbol: &str, mode: TradingMode) -> Result<Option<BotStatus>> {
        let value: Option<String> = {
            let conn = self.lock_read_connection("load_pair_status");
            let mut stmt = conn.prepare_cached(
                "SELECT status FROM pair_runtime WHERE symbol = ?1 AND mode = ?2 ORDER BY rowid DESC LIMIT 1",
            )?;
            stmt.query_row(params![symbol, mode.as_str()], |row| row.get(0))
                .optional()?
        };
        if let Some(value) = value {
            let raw = value
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(&value);
            return Ok(Some(BotStatus::from_db(raw)?));
        }
        // Only the former single strategy inherits the legacy global status.
        if let Some(config) = self.load_config()? {
            if config.exchange.symbol == symbol && config.exchange.trading_mode() == mode {
                return self.load_bot_status();
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn save_pair_status(
        &self,
        symbol: &str,
        mode: TradingMode,
        status: BotStatus,
    ) -> Result<()> {
        save_pair_status_on(
            &self.lock_connection("save_pair_status"),
            symbol,
            mode,
            status,
        )
    }

    pub fn load_config(&self) -> Result<Option<AppConfig>> {
        load_config_on(&self.lock_read_connection("load_config"))
    }

    pub(crate) async fn load_saved_config(self: &std::sync::Arc<Self>) -> Result<AppConfig> {
        self.run_blocking(|db| db.load_config())
            .await?
            .ok_or_else(|| anyhow::anyhow!("无法读取全局配置"))
    }

    pub fn save_config(&self, config: &AppConfig) -> Result<()> {
        let conn = self.lock_connection("save_config");
        save_config_on(&conn, config)?;
        if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
            ledger.set_initial_balance(config.effective_paper_initial_balance());
        }
        Ok(())
    }

    /// Merge while holding the database mutex so simultaneous pair updates cannot lose changes.
    pub fn save_pair_config(&self, symbol: &str, config: &AppConfig) -> Result<()> {
        let mut conn = self.lock_connection("save_pair_config");
        let tx = super::immediate_tx(&mut conn)?;
        save_pair_config_on(&tx, symbol, config)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn check_strategy_leg_available(
        &self,
        ignore_strategy_id: Option<&str>,
        symbol: &str,
        leg: crate::config::PositionLegScope,
    ) -> Result<()> {
        let conn = self.lock_read_connection("check_strategy_leg_available");
        let Some(mut saved) = load_config_on(&conn)? else {
            return Ok(());
        };
        saved.ensure_pair_list()?;
        crate::config::check_leg_conflict_against(
            &saved.strategies,
            ignore_strategy_id,
            symbol,
            leg,
        )
    }

    pub(crate) fn load_strategy_runtime_state(
        &self,
        strategy_id: &str,
        mode: TradingMode,
    ) -> Result<Option<(StrategyType, String)>> {
        let conn = self.lock_read_connection("load_strategy_runtime_state");
        let row: Option<(String, String)> = conn
            .prepare_cached(
                "SELECT strategy_type, state_json FROM strategy_runtime_state WHERE strategy_id = ?1 AND mode = ?2",
            )?
            .query_row(params![strategy_id, mode.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        row.map(|(ty, json)| Ok((StrategyType::from_db(&ty)?, json)))
            .transpose()
    }

    pub(crate) fn save_strategy_runtime_state(
        &self,
        strategy_id: &str,
        mode: TradingMode,
        strategy_type: StrategyType,
        state_json: &str,
    ) -> Result<()> {
        let conn = self.lock_connection("save_strategy_runtime_state");
        conn.prepare_cached(
            "INSERT INTO strategy_runtime_state (strategy_id, mode, strategy_type, state_json, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(strategy_id, mode) DO UPDATE SET
             strategy_type = excluded.strategy_type, state_json = excluded.state_json, updated_at = excluded.updated_at",
        )?
        .execute(params![
            strategy_id,
            mode.as_str(),
            strategy_type.as_str(),
            state_json,
            Utc::now().to_rfc3339()
        ])?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn delete_strategy_runtime_state(
        &self,
        strategy_id: &str,
        mode: TradingMode,
    ) -> Result<()> {
        let conn = self.lock_connection("delete_strategy_runtime_state");
        conn.prepare_cached(
            "DELETE FROM strategy_runtime_state WHERE strategy_id = ?1 AND mode = ?2",
        )?
        .execute(params![strategy_id, mode.as_str()])?;
        Ok(())
    }

    pub(crate) fn save_global_config(&self, global: &crate::config::GlobalConfig) -> Result<()> {
        let mut conn = self.lock_connection("save_global_config");
        let tx = super::immediate_tx(&mut conn)?;
        let mut saved = load_required_config_on(&tx)?;
        saved.ensure_pair_list()?;
        global.apply_to(&mut saved);
        saved.validate()?;
        save_config_on(&tx, &saved)?;
        tx.commit()?;
        if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
            ledger.set_initial_balance(saved.effective_paper_initial_balance());
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_membership_commit_hook(
        &self,
        operation: &'static str,
        reached: tokio::sync::oneshot::Sender<()>,
        resume: std::sync::mpsc::Receiver<()>,
    ) {
        *self.membership_commit_hook.lock().unwrap() = Some((operation, reached, resume));
    }

    #[cfg(test)]
    fn before_membership_commit(&self, operation: &'static str) {
        let hook = {
            let mut hook = self.membership_commit_hook.lock().unwrap();
            if hook
                .as_ref()
                .is_some_and(|(expected, _, _)| *expected == operation)
            {
                hook.take()
            } else {
                None
            }
        };
        if let Some((_, reached, resume)) = hook {
            let _ = reached.send(());
            let _ = resume.recv();
        }
    }

    /// Add a paused strategy and arm its guard atomically; returns `(strategy_id, was_dirty)`.
    /// When `force_fresh_id` is true, always allocates a brand-new non-reusable `strategy_id`.
    pub(crate) fn add_strategy_config(
        &self,
        config: &AppConfig,
        force_fresh_id: bool,
    ) -> Result<(String, bool)> {
        config.validate()?;
        let mut conn = self.lock_connection("add_strategy_config");
        let tx = super::immediate_tx(&mut conn)?;
        let mut saved = load_required_config_on(&tx)?;
        saved.ensure_pair_list()?;
        let strategy_id = if force_fresh_id {
            loop {
                let candidate = crate::config::new_strategy_id();
                if !saved.strategies.iter().any(|s| s.id == candidate) {
                    break candidate;
                }
            }
        } else {
            match config.resolved_strategy_config() {
                crate::config::StrategyConfig::Grid(g) => {
                    crate::config::legacy_grid_strategy_id(&config.exchange.symbol, g.direction)
                }
                crate::config::StrategyConfig::Martingale(m) => {
                    let dir = match m.direction {
                        crate::types::GridDirection::Long => "long",
                        crate::types::GridDirection::Short => "short",
                    };
                    format!(
                        "martingale_{}_{}",
                        config.exchange.symbol.trim().to_ascii_lowercase(),
                        dir
                    )
                }
                crate::config::StrategyConfig::Trend(t) => {
                    let dir = t.direction.as_str().to_ascii_lowercase();
                    format!(
                        "trend_{}_{}",
                        config.exchange.symbol.trim().to_ascii_lowercase(),
                        dir
                    )
                }
            }
        };
        anyhow::ensure!(
            !saved.strategies.iter().any(|s| s.id == strategy_id),
            "策略 ID 已存在"
        );
        crate::config::check_leg_conflict_against(
            &saved.strategies,
            None,
            &config.exchange.symbol,
            config.leg_scope(),
        )?;
        saved.strategies.push(StrategyInstanceConfig::new(
            strategy_id.clone(),
            config.exchange.symbol.clone(),
            config.strategy_name.clone(),
            config.resolved_strategy_config(),
        ));
        if config.strategy_type() == StrategyType::Grid
            && !saved
                .pairs
                .iter()
                .any(|p| p.symbol == config.exchange.symbol)
        {
            let mut pair = crate::config::TradingPairConfig::new(config.exchange.symbol.clone());
            pair.update_from(config);
            saved.pairs.push(pair);
        }
        save_config_on(&tx, &saved)?;
        let mode = config.exchange.trading_mode();
        save_strategy_status_on(
            &tx,
            &strategy_id,
            &config.exchange.symbol,
            mode,
            BotStatus::Paused,
        )?;
        let was_dirty =
            arm_strategy_execution_guard_on(&tx, &strategy_id, &config.exchange.symbol, mode)?;
        #[cfg(test)]
        self.before_membership_commit("add");
        tx.commit()?;
        #[cfg(test)]
        {
            drop(conn);
            self.before_membership_commit("add_after");
        }
        Ok((strategy_id, was_dirty))
    }

    /// Add a paused pair and arm its guard atomically; returns whether it was already dirty.
    /// The caller must use this result for startup recovery and must not arm it again.
    #[cfg(test)]
    pub(crate) fn add_pair_config(&self, config: &AppConfig) -> Result<bool> {
        let (_, was_dirty) = self.add_strategy_config(config, false)?;
        Ok(was_dirty)
    }

    pub(crate) fn remove_strategy_config(&self, id_or_symbol: &str) -> Result<String> {
        let mut conn = self.lock_connection("remove_strategy_config");
        let tx = super::immediate_tx(&mut conn)?;
        let mut saved = load_required_config_on(&tx)?;
        saved.ensure_pair_list()?;
        anyhow::ensure!(saved.strategies.len() > 1, "至少保留一个策略");
        let index = if let Some(idx) = saved.strategies.iter().position(|s| s.id == id_or_symbol) {
            idx
        } else {
            let matches: Vec<usize> = saved
                .strategies
                .iter()
                .enumerate()
                .filter_map(|(i, s)| (s.symbol == id_or_symbol).then_some(i))
                .collect();
            match matches.as_slice() {
                [] => return Err(anyhow::anyhow!("策略不存在")),
                [idx] => *idx,
                _ => anyhow::bail!("该交易对存在多个策略，请通过 strategy_id 删除"),
            }
        };
        let removed = saved.strategies.remove(index);
        let surviving_grid = saved
            .strategies
            .iter()
            .find(|s| s.symbol == removed.symbol && s.strategy.as_grid().is_some())
            .cloned();
        if let Some(survivor) = surviving_grid {
            if let Some(grid) = survivor.strategy.as_grid() {
                if let Some(pair) = saved.pairs.iter_mut().find(|p| p.symbol == removed.symbol) {
                    pair.grid = Some(*grid);
                }
            }
        } else if let Some(pair_idx) = saved.pairs.iter().position(|p| p.symbol == removed.symbol) {
            saved.pairs.remove(pair_idx);
        }
        if let Some(first) = saved.strategies.first() {
            saved.exchange.symbol = first.symbol.clone();
        }
        #[cfg(test)]
        self.before_membership_commit("remove");
        save_config_on(&tx, &saved)?;
        tx.execute(
            "DELETE FROM strategy_runtime_state WHERE strategy_id = ?1;",
            params![removed.id],
        )?;
        tx.commit()?;
        #[cfg(test)]
        {
            drop(conn);
            self.before_membership_commit("remove_after");
        }
        Ok(removed.id)
    }

    #[cfg(test)]
    pub(crate) fn remove_pair_config(&self, symbol: &str) -> Result<()> {
        self.remove_strategy_config(symbol).map(|_| ())
    }

    pub(crate) fn save_server_config_checked(
        &self,
        server: &crate::config::ServerConfig,
        baseline_version: Option<&str>,
    ) -> Result<()> {
        server.socket_addr()?;
        let mut conn = self.lock_connection("save_server_config_checked");
        let tx = super::immediate_tx(&mut conn)?;
        let mut saved = load_required_config_on(&tx)?;
        if baseline_version.is_some_and(|version| version != config_version(&saved.server)) {
            return Err(crate::config::ConfigVersionConflict(
                "服务设置已被其他请求修改，请刷新后重试",
            )
            .into());
        }
        saved.server = server.clone();
        save_config_on(&tx, &saved)?;
        tx.commit()?;
        Ok(())
    }

    /// A new configuration must never become durable without its current execution status.
    pub(crate) fn save_runtime_config(
        &self,
        config: &AppConfig,
        pair_scope: Option<&str>,
        status: BotStatus,
        previous_scope: (&str, TradingMode),
        credentials_changed: bool,
    ) -> Result<(BotStatus, bool)> {
        let mut conn = self.lock_connection("save_runtime_config");
        let tx = super::immediate_tx(&mut conn)?;
        let strategy_id = match pair_scope {
            Some(symbol) => {
                if config
                    .strategy_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty())
                {
                    let id = config.resolved_strategy_id();
                    save_strategy_config_on(&tx, &id, config)?;
                    id
                } else {
                    save_pair_config_on(&tx, symbol, config)?;
                    resolve_strategy_id_for_symbol_on(&tx, symbol)
                }
            }
            None => {
                save_config_on(&tx, config)?;
                config.resolved_strategy_id()
            }
        };
        let mode = config.exchange.trading_mode();
        let switching = previous_scope != (config.exchange.symbol.as_str(), mode);
        arm_strategy_execution_guard_on(&tx, &strategy_id, &config.exchange.symbol, mode)?;
        // A different account scope or rotated API credentials always requires a fresh
        // manual resume, even when its execution guard has never been armed before.
        let guarded = switching || credentials_changed;
        if switching {
            // Never let the abandoned mode keep a Running status: the mode now
            // derives from globally persisted credentials, so a crash between
            // this pair commit and the global commit must not resume it live.
            save_strategy_status_on(
                &tx,
                &strategy_id,
                previous_scope.0,
                previous_scope.1,
                BotStatus::Paused,
            )?;
            tx.prepare_cached(
                "UPDATE pair_execution_guard SET dirty = 0 WHERE strategy_id = ?1 AND mode = ?2",
            )?
            .execute(params![strategy_id, previous_scope.1.as_str()])?;
        }
        let status = if guarded { BotStatus::Paused } else { status };
        save_strategy_status_on(&tx, &strategy_id, &config.exchange.symbol, mode, status)?;
        if pair_scope.is_none() {
            save_bot_status_on(&tx, status)?;
        }
        tx.commit()?;
        if pair_scope.is_none() {
            if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
                ledger.set_initial_balance(config.effective_paper_initial_balance());
            }
        }
        Ok((status, guarded))
    }

    pub(crate) fn save_strategy_runtime_status(
        &self,
        strategy_id: &str,
        symbol: &str,
        mode: TradingMode,
        status: BotStatus,
        legacy: bool,
    ) -> Result<()> {
        let mut conn = self.lock_connection("save_strategy_runtime_status");
        let tx = super::immediate_tx(&mut conn)?;
        save_strategy_status_on(&tx, strategy_id, symbol, mode, status)?;
        if legacy {
            save_bot_status_on(&tx, status)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Legacy writers also update the scoped row so switching configuration formats is reversible.
    #[cfg(test)]
    pub(crate) fn save_runtime_status(
        &self,
        symbol: &str,
        mode: TradingMode,
        status: BotStatus,
        legacy: bool,
    ) -> Result<()> {
        let mut conn = self.lock_connection("save_runtime_status");
        let tx = super::immediate_tx(&mut conn)?;
        save_pair_status_on(&tx, symbol, mode, status)?;
        if legacy {
            save_bot_status_on(&tx, status)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn arm_strategy_execution_guard(
        &self,
        strategy_id: &str,
        symbol: &str,
        mode: TradingMode,
    ) -> Result<bool> {
        let mut conn = self.lock_connection("arm_strategy_execution_guard");
        let tx = super::immediate_tx(&mut conn)?;
        let dirty = arm_strategy_execution_guard_on(&tx, strategy_id, symbol, mode)?;
        tx.commit()?;
        Ok(dirty)
    }

    pub(crate) fn clear_strategy_execution_guard(
        &self,
        strategy_id: &str,
        mode: TradingMode,
    ) -> Result<()> {
        let conn = self.lock_connection("clear_strategy_execution_guard");
        conn.prepare_cached(
            "UPDATE pair_execution_guard SET dirty = 0 WHERE strategy_id = ?1 AND mode = ?2",
        )?
        .execute(params![strategy_id, mode.as_str()])?;
        Ok(())
    }

    /// Arm before starting an engine. An armed guard means the previous engine
    /// did not finish a clean shutdown, so its saved Running state is unsafe.
    #[cfg(test)]
    pub(crate) fn arm_execution_guard(&self, symbol: &str, mode: TradingMode) -> Result<bool> {
        let mut conn = self.lock_connection("arm_execution_guard");
        let tx = super::immediate_tx(&mut conn)?;
        let strategy_id = resolve_strategy_id_for_symbol_on(&tx, symbol);
        let dirty = arm_strategy_execution_guard_on(&tx, &strategy_id, symbol, mode)?;
        tx.commit()?;
        Ok(dirty)
    }

    #[cfg(test)]
    pub(crate) fn clear_execution_guard(&self, symbol: &str, mode: TradingMode) -> Result<()> {
        let conn = self.lock_connection("clear_execution_guard");
        conn.prepare_cached(
            "UPDATE pair_execution_guard SET dirty = 0 WHERE symbol = ?1 AND mode = ?2",
        )?
        .execute(params![symbol, mode.as_str()])?;
        Ok(())
    }
}

pub(super) fn load_config_on(conn: &Connection) -> Result<Option<AppConfig>> {
    conn.prepare_cached("SELECT config_json FROM app_config WHERE id = 1")?
        .query_row([], |row| row.get::<_, String>(0))
        .optional()?
        .map(|json| {
            serde_json::from_str(&json)
                .context("Failed to deserialize AppConfig from SQLite database")
        })
        .transpose()
}

fn load_required_config_on(conn: &Connection) -> Result<AppConfig> {
    load_config_on(conn)?.context("Missing AppConfig in SQLite database")
}

pub(super) fn load_raw_config_value_on(conn: &Connection) -> Result<Option<serde_json::Value>> {
    let stored: Option<String> = conn
        .query_row(
            "SELECT config_json FROM app_config WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(stored.and_then(|json| serde_json::from_str(&json).ok()))
}

pub(super) fn save_raw_config_value_on(
    conn: &Connection,
    config: &serde_json::Value,
) -> Result<()> {
    conn.execute(
        "UPDATE app_config SET config_json = ?1, updated_at = ?2 WHERE id = 1",
        params![
            serde_json::to_string_pretty(config)?,
            Utc::now().to_rfc3339()
        ],
    )?;
    Ok(())
}

fn save_config_on(conn: &Connection, config: &AppConfig) -> Result<()> {
    let json =
        serde_json::to_string_pretty(config).context("Failed to serialize AppConfig to JSON")?;
    conn.prepare_cached(
        "INSERT INTO app_config (id, symbol, config_json, updated_at) VALUES (1, ?1, ?2, ?3)
         ON CONFLICT(id) DO UPDATE SET symbol = excluded.symbol,
         config_json = excluded.config_json, updated_at = excluded.updated_at",
    )?
    .execute(params![
        config.exchange.symbol,
        json,
        Utc::now().to_rfc3339()
    ])
    .context("Failed to save config to SQLite database")?;
    Ok(())
}

/// Process-local keyed version: configuration secrets cannot be guessed from this value.
pub(crate) fn config_version<T: serde::Serialize>(value: &T) -> String {
    use hmac::{Hmac, Mac};
    use rand::RngCore;
    use sha2::Sha256;
    static KEY: std::sync::LazyLock<[u8; 32]> = std::sync::LazyLock::new(|| {
        let mut key = [0; 32];
        rand::rngs::OsRng.fill_bytes(&mut key);
        key
    });
    struct MacWriter(hmac::Hmac<sha2::Sha256>);
    impl std::io::Write for MacWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = MacWriter(Hmac::<Sha256>::new_from_slice(&*KEY).expect("valid HMAC key"));
    if let Err(error) = serde_json::to_writer(&mut writer, value) {
        warn!(%error, "Failed to serialize configuration for version digest");
    }
    hex::encode(writer.0.finalize().into_bytes())
}

fn save_strategy_config_on(conn: &Connection, strategy_id: &str, config: &AppConfig) -> Result<()> {
    let mut saved = load_required_config_on(conn)?;
    saved.ensure_pair_list()?;
    crate::config::check_leg_conflict_against(
        &saved.strategies,
        Some(strategy_id),
        &config.exchange.symbol,
        config.leg_scope(),
    )?;
    let entry = saved
        .strategies
        .iter_mut()
        .find(|entry| entry.id == strategy_id)
        .with_context(|| format!("策略 {} 不在已保存的配置中", strategy_id))?;
    anyhow::ensure!(
        entry.symbol == config.exchange.symbol,
        "交易对不能直接重命名，请在页面中添加新策略"
    );
    entry.name = crate::config::normalized_strategy_name(config.strategy_name.clone());
    entry.strategy = config.resolved_strategy_config();
    if config.strategy_type() == StrategyType::Grid {
        if let Some(pair) = saved.pairs.iter_mut().find(|p| p.symbol == entry.symbol) {
            pair.update_from(config);
        }
    }
    save_config_on(conn, &saved)
}

fn save_pair_config_on(conn: &Connection, symbol: &str, config: &AppConfig) -> Result<()> {
    anyhow::ensure!(
        symbol == config.exchange.symbol,
        "交易对不能直接重命名，请在页面中添加新交易对"
    );
    let mut saved = load_required_config_on(conn)?;
    if let Some(entry) = saved
        .strategies
        .iter_mut()
        .find(|entry| entry.symbol == symbol)
    {
        entry.name = crate::config::normalized_strategy_name(config.strategy_name.clone());
        entry.strategy = config.resolved_strategy_config();
    }
    let pair = saved
        .pairs
        .iter_mut()
        .find(|pair| pair.symbol == symbol)
        .with_context(|| format!("交易对 {} 不在已保存的配置中", symbol))?;
    pair.update_from(config);
    save_config_on(conn, &saved)
}

fn arm_strategy_execution_guard_on(
    conn: &Connection,
    strategy_id: &str,
    symbol: &str,
    mode: TradingMode,
) -> Result<bool> {
    let dirty: Option<bool> = conn
        .prepare_cached(
            "SELECT dirty FROM pair_execution_guard WHERE strategy_id = ?1 AND mode = ?2",
        )?
        .query_row(params![strategy_id, mode.as_str()], |row| row.get(0))
        .optional()?;
    conn.prepare_cached(
        "INSERT INTO pair_execution_guard (strategy_id, symbol, mode, dirty) VALUES (?1, ?2, ?3, 1)
         ON CONFLICT(strategy_id, mode) DO UPDATE SET symbol = excluded.symbol, dirty = 1",
    )?
    .execute(params![strategy_id, symbol, mode.as_str()])?;
    Ok(dirty.unwrap_or(false))
}

pub(super) fn save_strategy_status_on(
    conn: &Connection,
    strategy_id: &str,
    symbol: &str,
    mode: TradingMode,
    status: BotStatus,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO pair_runtime (strategy_id, symbol, mode, status, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(strategy_id, mode) DO UPDATE SET symbol = excluded.symbol, status = excluded.status, updated_at = excluded.updated_at",
    )?
    .execute(params![
        strategy_id,
        symbol,
        mode.as_str(),
        status.as_str(),
        Utc::now().to_rfc3339()
    ])?;
    Ok(())
}

pub(super) fn save_pair_status_on(
    conn: &Connection,
    symbol: &str,
    mode: TradingMode,
    status: BotStatus,
) -> Result<()> {
    let strategy_id = resolve_strategy_id_for_symbol_on(conn, symbol);
    save_strategy_status_on(conn, &strategy_id, symbol, mode, status)
}

fn save_bot_status_on(conn: &Connection, status: BotStatus) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO bot_runtime (id, status, updated_at) VALUES (1, ?1, ?2)
         ON CONFLICT(id) DO UPDATE SET status = excluded.status, updated_at = excluded.updated_at",
    )?
    .execute(params![status.as_str(), Utc::now().to_rfc3339()])?;
    Ok(())
}
