use super::{config_runtime::resolve_strategy_id_for_symbol_on, immediate_tx, Database};
use anyhow::Result;
use rusqlite::{params, Connection};

pub(crate) const MAX_CLEARED_TRADE_IDS_PER_MODE: i64 = 4096;
pub(crate) const MAX_CLEARED_PAIR_OPENINGS_PER_SCOPE: i64 = 4096;

impl Database {
    /// Delete analysis history atomically while preserving order deduplication
    /// and the execution frontier needed by a running or restarted strategy.
    #[cfg(test)]
    pub(crate) fn clear_trade_history(&self) -> Result<usize> {
        Ok(self.clear_selected_database(true, false)?.0)
    }

    pub(crate) fn clear_selected_database(
        &self,
        trades: bool,
        snapshots: bool,
    ) -> Result<(usize, usize)> {
        let mut conn = self.lock_connection("clear_selected_database");
        let tx = immediate_tx(&mut conn)?;
        let deleted_trades = if trades {
            clear_trades_on(&tx, None)?
        } else {
            0
        };
        let deleted_snapshots = if snapshots {
            let hourly = tx.execute("DELETE FROM account_hourly_snapshots", [])?;
            let daily = tx.execute("DELETE FROM daily_snapshots", [])?;
            hourly + daily
        } else {
            0
        };
        let _commit_guard = trades.then(|| self.begin_trade_commit());
        tx.commit()?;
        if trades {
            #[cfg(test)]
            self.before_revision_publish();
            self.trade_revisions.clear_all();
            self.trade_clear_revisions.clear_all();
        }
        Ok((deleted_trades, deleted_snapshots))
    }

    /// Clear every mode for one symbol while retaining recovery metadata.
    #[cfg(test)]
    pub(crate) fn clear_trade_history_for_symbol(&self, symbol: &str) -> Result<usize> {
        let mut conn = self.lock_connection("clear_trade_history_for_symbol");
        let tx = immediate_tx(&mut conn)?;
        let strategy_id = resolve_strategy_id_for_symbol_on(&tx, symbol);
        let deleted = clear_trades_on(&tx, Some(symbol))?;
        let _commit_guard = self.begin_trade_commit();
        tx.commit()?;
        self.publish_trade_revisions(&[symbol, &strategy_id]);
        self.trade_clear_revisions
            .publish_many(&[symbol, &strategy_id]);
        Ok(deleted)
    }

    pub(crate) fn clear_trade_history_for_strategy(
        &self,
        strategy_id: &str,
        symbol: &str,
    ) -> Result<usize> {
        let mut conn = self.lock_connection("clear_trade_history_for_strategy");
        let tx = immediate_tx(&mut conn)?;
        let deleted = clear_trades_for_strategy_on(&tx, strategy_id, symbol)?;
        let _commit_guard = self.begin_trade_commit();
        tx.commit()?;
        self.publish_trade_revisions(&[symbol, strategy_id]);
        self.trade_clear_revisions
            .publish_many(&[symbol, strategy_id]);
        Ok(deleted)
    }
}

fn clear_trades_for_strategy_on(tx: &Connection, strategy_id: &str, symbol: &str) -> Result<usize> {
    tx.execute(
        "INSERT INTO execution_frontiers (strategy_id, symbol, mode, side, price, timestamp)
         SELECT strategy_id, symbol, mode, side, price, timestamp FROM (
             SELECT COALESCE(NULLIF(strategy_id, ''), ?1) AS strategy_id, symbol, mode, side, price, timestamp,
                    ROW_NUMBER() OVER (
                        PARTITION BY COALESCE(NULLIF(strategy_id, ''), ?1), mode ORDER BY timestamp DESC, rowid DESC
                    ) AS rank
             FROM trades WHERE strategy_id = ?1 AND trade_id NOT LIKE 'reverse:%'
         ) WHERE rank = 1
         ON CONFLICT(strategy_id, mode) DO UPDATE SET
             symbol = excluded.symbol, side = excluded.side, price = excluded.price, timestamp = excluded.timestamp
         WHERE excluded.timestamp >= execution_frontiers.timestamp",
        params![strategy_id],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO cleared_trade_ids (trade_id, client_order_id, mode)
         SELECT trade_id, client_order_id, mode FROM trades
         WHERE strategy_id = ?1
         ORDER BY timestamp ASC, rowid ASC",
        params![strategy_id],
    )?;
    trim_cleared_trade_ids(tx)?;
    tx.execute(
        "INSERT OR IGNORE INTO cleared_pair_openings (strategy_id, symbol, mode, client_order_id, side, price, quantity)
         SELECT strategy_id, symbol, mode, client_order_id, side, price, quantity FROM (
             SELECT COALESCE(NULLIF(strategy_id, ''), ?1) AS strategy_id, symbol, mode, client_order_id, side, price, quantity, timestamp, rowid AS src_rowid,
                    ROW_NUMBER() OVER (PARTITION BY COALESCE(NULLIF(strategy_id, ''), ?1), mode, client_order_id
                                       ORDER BY timestamp DESC, rowid DESC) AS rank
             FROM trades WHERE strategy_id = ?1
         ) WHERE rank = 1
         ORDER BY timestamp ASC, src_rowid ASC",
        params![strategy_id],
    )?;
    tx.execute(
        "DELETE FROM cleared_pair_openings
         WHERE rowid IN (
             SELECT rowid FROM (
                 SELECT rowid, ROW_NUMBER() OVER (PARTITION BY strategy_id, mode ORDER BY rowid DESC) AS rn
                 FROM cleared_pair_openings
                 WHERE strategy_id = ?1
             ) WHERE rn > ?2
         )",
        params![strategy_id, MAX_CLEARED_PAIR_OPENINGS_PER_SCOPE],
    )?;
    let deleted = tx.execute(
        "DELETE FROM trades WHERE strategy_id = ?1",
        params![strategy_id],
    )?;
    tx.execute(
        "DELETE FROM trade_hourly_rollups WHERE symbol = ?1",
        params![symbol],
    )?;
    tx.execute(
        "DELETE FROM trade_pnl_rollups WHERE symbol = ?1",
        params![symbol],
    )?;
    tx.execute(
        "DELETE FROM scoped_grid_stats WHERE strategy_id = ?1",
        params![strategy_id],
    )?;
    Ok(deleted)
}

fn trim_cleared_trade_ids(tx: &Connection) -> Result<()> {
    tx.execute(
        "DELETE FROM cleared_trade_ids
         WHERE rowid IN (
             SELECT rowid FROM (
                 SELECT rowid, ROW_NUMBER() OVER (PARTITION BY mode ORDER BY rowid DESC) AS rn
                 FROM cleared_trade_ids
             ) WHERE rn > ?1
         )",
        params![MAX_CLEARED_TRADE_IDS_PER_MODE],
    )?;
    Ok(())
}

fn clear_trades_on(tx: &Connection, symbol: Option<&str>) -> Result<usize> {
    if let Some(symbol) = symbol {
        let fallback_id = resolve_strategy_id_for_symbol_on(tx, symbol);
        tx.execute(
            "INSERT INTO execution_frontiers (strategy_id, symbol, mode, side, price, timestamp)
             SELECT strategy_id, symbol, mode, side, price, timestamp FROM (
                 SELECT COALESCE(NULLIF(strategy_id, ''), ?2) AS strategy_id, symbol, mode, side, price, timestamp,
                        ROW_NUMBER() OVER (
                            PARTITION BY COALESCE(NULLIF(strategy_id, ''), ?2), mode ORDER BY timestamp DESC, rowid DESC
                        ) AS rank
                 FROM trades WHERE symbol = ?1 AND trade_id NOT LIKE 'reverse:%'
             ) WHERE rank = 1
             ON CONFLICT(strategy_id, mode) DO UPDATE SET
                 symbol = excluded.symbol, side = excluded.side, price = excluded.price, timestamp = excluded.timestamp
             WHERE excluded.timestamp >= execution_frontiers.timestamp",
            params![symbol, fallback_id],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO cleared_trade_ids (trade_id, client_order_id, mode)
             SELECT trade_id, client_order_id, mode FROM trades
             WHERE symbol = ?1
             ORDER BY timestamp ASC, rowid ASC",
            params![symbol],
        )?;
    } else {
        tx.execute(
            "INSERT INTO execution_frontiers (strategy_id, symbol, mode, side, price, timestamp)
             SELECT strategy_id, symbol, mode, side, price, timestamp FROM (
                 SELECT COALESCE(NULLIF(strategy_id, ''), 'grid_' || lower(symbol) || '_long') AS strategy_id, symbol, mode, side, price, timestamp,
                        ROW_NUMBER() OVER (
                            PARTITION BY COALESCE(NULLIF(strategy_id, ''), 'grid_' || lower(symbol) || '_long'), mode ORDER BY timestamp DESC, rowid DESC
                        ) AS rank
                 FROM trades WHERE trade_id NOT LIKE 'reverse:%'
             ) WHERE rank = 1
             ON CONFLICT(strategy_id, mode) DO UPDATE SET
                 symbol = excluded.symbol, side = excluded.side, price = excluded.price, timestamp = excluded.timestamp
             WHERE excluded.timestamp >= execution_frontiers.timestamp",
            [],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO cleared_trade_ids (trade_id, client_order_id, mode)
             SELECT trade_id, client_order_id, mode FROM trades
             ORDER BY timestamp ASC, rowid ASC",
            [],
        )?;
    }
    trim_cleared_trade_ids(tx)?;
    preserve_pair_openings_on(tx, symbol)?;
    let deleted = if let Some(symbol) = symbol {
        let deleted = tx.execute("DELETE FROM trades WHERE symbol = ?1", params![symbol])?;
        tx.execute(
            "DELETE FROM trade_hourly_rollups WHERE symbol = ?1",
            params![symbol],
        )?;
        tx.execute(
            "DELETE FROM trade_pnl_rollups WHERE symbol = ?1",
            params![symbol],
        )?;
        tx.execute(
            "DELETE FROM scoped_grid_stats WHERE symbol = ?1",
            params![symbol],
        )?;
        deleted
    } else {
        let deleted = tx.execute("DELETE FROM trades", [])?;
        tx.execute("DELETE FROM trade_hourly_rollups", [])?;
        tx.execute("DELETE FROM trade_pnl_rollups", [])?;
        tx.execute("DELETE FROM scoped_grid_stats", [])?;
        tx.execute("DELETE FROM grid_stats", [])?;
        deleted
    };
    Ok(deleted)
}

fn preserve_pair_openings_on(conn: &Connection, symbol: Option<&str>) -> Result<()> {
    if let Some(symbol) = symbol {
        let fallback_id = resolve_strategy_id_for_symbol_on(conn, symbol);
        conn.execute(
            "INSERT OR IGNORE INTO cleared_pair_openings (strategy_id, symbol, mode, client_order_id, side, price, quantity)
             SELECT strategy_id, symbol, mode, client_order_id, side, price, quantity FROM (
                 SELECT COALESCE(NULLIF(strategy_id, ''), ?2) AS strategy_id, symbol, mode, client_order_id, side, price, quantity, timestamp, rowid AS src_rowid,
                        ROW_NUMBER() OVER (PARTITION BY COALESCE(NULLIF(strategy_id, ''), ?2), mode, client_order_id
                                           ORDER BY timestamp DESC, rowid DESC) AS rank
                 FROM trades WHERE symbol = ?1
             ) WHERE rank = 1
             ORDER BY timestamp ASC, src_rowid ASC",
            params![symbol, fallback_id],
        )?;
        conn.execute(
            "DELETE FROM cleared_pair_openings
             WHERE rowid IN (
                 SELECT rowid FROM (
                     SELECT rowid, ROW_NUMBER() OVER (PARTITION BY strategy_id, mode ORDER BY rowid DESC) AS rn
                     FROM cleared_pair_openings
                     WHERE symbol = ?1
                 ) WHERE rn > ?2
             )",
            params![symbol, MAX_CLEARED_PAIR_OPENINGS_PER_SCOPE],
        )?;
    } else {
        conn.execute(
            "INSERT OR IGNORE INTO cleared_pair_openings (strategy_id, symbol, mode, client_order_id, side, price, quantity)
             SELECT strategy_id, symbol, mode, client_order_id, side, price, quantity FROM (
                 SELECT COALESCE(NULLIF(strategy_id, ''), 'grid_' || lower(symbol) || '_long') AS strategy_id, symbol, mode, client_order_id, side, price, quantity, timestamp, rowid AS src_rowid,
                        ROW_NUMBER() OVER (PARTITION BY COALESCE(NULLIF(strategy_id, ''), 'grid_' || lower(symbol) || '_long'), mode, client_order_id
                                           ORDER BY timestamp DESC, rowid DESC) AS rank
                 FROM trades
             ) WHERE rank = 1
             ORDER BY timestamp ASC, src_rowid ASC",
            [],
        )?;
        conn.execute(
            "DELETE FROM cleared_pair_openings
             WHERE rowid IN (
                 SELECT rowid FROM (
                     SELECT rowid, ROW_NUMBER() OVER (PARTITION BY strategy_id, mode ORDER BY rowid DESC) AS rn
                     FROM cleared_pair_openings
                 ) WHERE rn > ?1
             )",
            params![MAX_CLEARED_PAIR_OPENINGS_PER_SCOPE],
        )?;
    }
    Ok(())
}
