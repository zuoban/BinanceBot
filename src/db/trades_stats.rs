use super::{
    config_runtime::resolve_strategy_id_for_symbol_on, decimal_col,
    grid_stats::save_scoped_stats_for_strategy_on, hourly, immediate_tx, Database,
};
use crate::config::StrategyType;
use crate::sync_ext::MutexUnpoisonedExt;
use crate::types::{
    AccountInfo, GridOrder, GridStats, OrderSide, PositionInfo, TradeRecord, TradingMode,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use rust_decimal::Decimal;
use std::str::FromStr;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderFillDbOutcome {
    Inserted,
    Duplicate,
    AlreadyRecorded,
}
impl Database {
    pub(crate) fn trade_data_revision(&self) -> u64 {
        self.trade_revisions.current()
    }

    #[cfg(test)]
    pub(super) fn before_revision_publish(&self) {
        if let Some((reached, resume)) = self.revision_publish_hook.lock().unwrap().as_ref() {
            reached.send(()).unwrap();
            resume.recv().unwrap();
        }
    }

    pub(crate) fn symbol_trade_revision(&self, scope: &str) -> u64 {
        self.trade_revisions.for_scope(scope)
    }

    pub(super) fn publish_trade_revisions(&self, scopes: &[&str]) {
        #[cfg(test)]
        self.before_revision_publish();
        self.trade_revisions.publish_many(scopes);
    }

    #[cfg(test)]
    pub(crate) fn insert_trade(&self, trade: &TradeRecord) -> Result<bool> {
        let mut conn = self.lock_connection("insert_trade");
        // Acquire write intent before deduplication reads so contention can use
        // SQLite's busy handler instead of failing a deferred lock upgrade.
        let tx = immediate_tx(&mut conn)?;
        let resolved_id = trade
            .strategy_id
            .clone()
            .unwrap_or_else(|| resolve_strategy_id_for_symbol_on(&tx, &trade.symbol));
        let inserted = insert_trade_on(&tx, trade, &resolved_id)?;
        let _commit_guard = inserted.then(|| self.begin_trade_commit());
        tx.commit()?;
        if inserted {
            if matches!(trade.mode, TradingMode::Paper | TradingMode::Unknown) {
                if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
                    ledger.record_legacy_for(&resolved_id, &trade.symbol);
                }
            }
            self.publish_trade_revisions(&[&trade.symbol, &resolved_id]);
        }
        Ok(inserted)
    }

    pub fn insert_trade_with_stats(&self, trade: &TradeRecord, stats: &GridStats) -> Result<bool> {
        self.insert_trade_with_paper_recovery(trade, stats, None, None, None)
    }

    #[cfg(test)]
    pub(crate) fn insert_trade_with_recovery(
        &self,
        trade: &TradeRecord,
        stats: &GridStats,
        pair_intent: Option<&GridOrder>,
        consumed_pair_source: Option<&str>,
    ) -> Result<bool> {
        self.insert_trade_with_paper_recovery(trade, stats, pair_intent, consumed_pair_source, None)
    }

    pub(crate) fn insert_trade_with_paper_recovery(
        &self,
        trade: &TradeRecord,
        stats: &GridStats,
        pair_intent: Option<&GridOrder>,
        consumed_pair_source: Option<&str>,
        paper_state: Option<&(PositionInfo, AccountInfo)>,
    ) -> Result<bool> {
        Ok(matches!(
            self.insert_trade_with_paper_recovery_inner(
                trade,
                stats,
                pair_intent,
                consumed_pair_source,
                paper_state,
                false,
            )?,
            OrderFillDbOutcome::Inserted
        ))
    }

    pub(crate) fn insert_trade_with_paper_recovery_inner(
        &self,
        trade: &TradeRecord,
        stats: &GridStats,
        pair_intent: Option<&GridOrder>,
        consumed_pair_source: Option<&str>,
        paper_state: Option<&(PositionInfo, AccountInfo)>,
        dedup_client_order_id: bool,
    ) -> Result<OrderFillDbOutcome> {
        anyhow::ensure!(
            paper_state.is_none() || trade.mode == TradingMode::Paper,
            "Paper state requires a paper trade"
        );
        let mut conn = self.lock_connection("insert_trade_with_recovery");
        if dedup_client_order_id
            && has_recorded_order_on(&conn, &trade.client_order_id, trade.mode)?
        {
            if trade.mode != TradingMode::Paper {
                conn.prepare_cached("DELETE FROM managed_orders WHERE client_order_id = ?1;")?
                    .execute(params![trade.client_order_id])?;
            }
            return Ok(OrderFillDbOutcome::AlreadyRecorded);
        }
        let tx = immediate_tx(&mut conn)?;
        let resolved_id = trade
            .strategy_id
            .clone()
            .unwrap_or_else(|| resolve_strategy_id_for_symbol_on(&tx, &trade.symbol));
        let inserted = insert_trade_on(&tx, trade, &resolved_id)?;
        if inserted {
            persist_inserted_trade_recovery_on(
                &tx,
                trade,
                &resolved_id,
                stats,
                pair_intent,
                paper_state,
            )?;
        }
        if trade.mode != TradingMode::Paper {
            tx.prepare_cached("DELETE FROM managed_orders WHERE client_order_id = ?1;")?
                .execute(params![trade.client_order_id])?;
        }
        if let Some(parent) = consumed_pair_source {
            tx.prepare_cached("DELETE FROM pair_intents WHERE parent_client_order_id = ?1;")?
                .execute(params![parent])?;
        }
        // `conn` remains locked until after `paper_ledger` updates, so no reader can
        // observe the committed SQLite transaction before the cached contribution lands,
        // while async readers never block on SQLite `fsync` during `tx.commit()`.
        let _commit_guard = inserted.then(|| self.begin_trade_commit());
        tx.commit()?;
        if inserted {
            if matches!(trade.mode, TradingMode::Paper | TradingMode::Unknown) {
                if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
                    if let Some((position, account)) = paper_state {
                        ledger.commit(&resolved_id, &trade.symbol, position, account);
                    } else {
                        ledger.record_legacy_for(&resolved_id, &trade.symbol);
                    }
                }
            }
            self.publish_trade_revisions(&[&trade.symbol, &resolved_id]);
        }
        Ok(if inserted {
            OrderFillDbOutcome::Inserted
        } else {
            OrderFillDbOutcome::Duplicate
        })
    }

    #[cfg(test)]
    pub(crate) fn get_trade_by_client_id(
        &self,
        client_order_id: &str,
        mode: TradingMode,
    ) -> Result<Option<TradeRecord>> {
        let conn = self.lock_connection("get_trade_by_client_id");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "WHERE client_order_id = ?1 AND mode = ?2 ORDER BY timestamp DESC LIMIT 1;"
        ))?;
        let mut rows = stmt.query(params![client_order_id, mode.as_str()])?;
        rows.next()?
            .map(trade_from_row)
            .transpose()
            .map_err(Into::into)
    }

    pub(crate) fn get_pair_opening_for_strategy(
        &self,
        strategy_id: &str,
        symbol: &str,
        client_order_id: &str,
        mode: TradingMode,
    ) -> Result<Option<(OrderSide, Decimal, Decimal)>> {
        let conn = self.lock_read_connection("get_pair_opening_for_strategy");
        let value: Option<(String, String, String)> = conn
            .prepare_cached(
                "SELECT side, price, quantity FROM (
                     SELECT * FROM (
                         SELECT side, price, quantity, 0 AS priority, timestamp FROM trades
                         WHERE strategy_id = ?1 AND client_order_id = ?2 AND mode = ?3
                         ORDER BY timestamp DESC LIMIT 1
                     )
                     UNION ALL
                     SELECT side, price, quantity, 1 AS priority, '' AS timestamp FROM cleared_pair_openings
                     WHERE strategy_id = ?1 AND client_order_id = ?2 AND mode = ?3
                 ) ORDER BY priority, timestamp DESC LIMIT 1",
            )?
            .query_row(params![strategy_id, client_order_id, mode.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()?;
        let _ = symbol;
        value
            .map(|(side, price, quantity)| {
                Ok((
                    parse_order_side(&side)?,
                    Decimal::from_str(&price)?,
                    Decimal::from_str(&quantity)?,
                ))
            })
            .transpose()
    }

    /// Look up the data required by a paired cycle, including cleared history.
    #[cfg(test)]
    pub(crate) fn get_pair_opening(
        &self,
        symbol: &str,
        client_order_id: &str,
        mode: TradingMode,
    ) -> Result<Option<(OrderSide, Decimal, Decimal)>> {
        let conn = self.lock_read_connection("get_pair_opening");
        let value: Option<(String, String, String)> = conn
            .prepare_cached(
                "SELECT side, price, quantity FROM (
                     SELECT * FROM (
                         SELECT side, price, quantity, 0 AS priority, timestamp FROM trades
                         WHERE symbol = ?1 AND client_order_id = ?2 AND mode = ?3
                         ORDER BY timestamp DESC LIMIT 1
                     )
                     UNION ALL
                     SELECT side, price, quantity, 1 AS priority, '' AS timestamp FROM cleared_pair_openings
                     WHERE symbol = ?1 AND client_order_id = ?2 AND mode = ?3
                 ) ORDER BY priority, timestamp DESC LIMIT 1",
            )?
            .query_row(params![symbol, client_order_id, mode.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()?;
        value
            .map(|(side, price, quantity)| {
                Ok((
                    parse_order_side(&side)?,
                    Decimal::from_str(&price)?,
                    Decimal::from_str(&quantity)?,
                ))
            })
            .transpose()
    }

    pub(crate) fn has_recorded_order(
        &self,
        client_order_id: &str,
        mode: TradingMode,
    ) -> Result<bool> {
        let conn = self.lock_read_connection("has_recorded_order");
        has_recorded_order_on(&conn, client_order_id, mode)
    }

    /// Restore the execution frontier for this strategy and mode.
    pub(crate) fn last_fill_for_strategy(
        &self,
        strategy_id: &str,
        mode: TradingMode,
    ) -> Result<Option<(OrderSide, Decimal)>> {
        let conn = self.lock_read_connection("last_fill_for_strategy");
        let mut stmt = conn.prepare_cached(
            "SELECT side, price FROM (
                 SELECT * FROM (
                     SELECT side, price, timestamp, rowid AS sequence FROM trades
                     WHERE strategy_id = ?1 AND mode = ?2 AND trade_id NOT LIKE 'reverse:%'
                     ORDER BY timestamp DESC, rowid DESC LIMIT 1
                 )
                 UNION ALL
                 SELECT side, price, timestamp, 0 AS sequence FROM execution_frontiers
                 WHERE strategy_id = ?1 AND mode = ?2
             ) ORDER BY timestamp DESC, sequence DESC LIMIT 1;",
        )?;
        let value: Option<(String, String)> = stmt
            .query_row(params![strategy_id, mode.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        value
            .map(|(side, price)| {
                let side = parse_order_side(&side)?;
                let price = Decimal::from_str(&price)?;
                anyhow::ensure!(price > Decimal::ZERO, "invalid saved fill price: {}", price);
                Ok((side, price))
            })
            .transpose()
    }

    /// Restore the execution frontier for this symbol and mode.
    pub fn last_fill_for(
        &self,
        symbol: &str,
        mode: TradingMode,
    ) -> Result<Option<(OrderSide, Decimal)>> {
        let conn = self.lock_read_connection("last_fill_for");
        let mut stmt = conn.prepare_cached(
            "SELECT side, price FROM (
                 SELECT * FROM (
                     SELECT side, price, timestamp, rowid AS sequence FROM trades
                     WHERE symbol = ?1 AND mode = ?2 AND trade_id NOT LIKE 'reverse:%'
                     ORDER BY timestamp DESC, rowid DESC LIMIT 1
                 )
                 UNION ALL
                 SELECT side, price, timestamp, 0 AS sequence FROM execution_frontiers
                 WHERE symbol = ?1 AND mode = ?2
             ) ORDER BY timestamp DESC, sequence DESC LIMIT 1;",
        )?;
        let value: Option<(String, String)> = stmt
            .query_row(params![symbol, mode.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        value
            .map(|(side, price)| {
                let side = parse_order_side(&side)?;
                let price = Decimal::from_str(&price)?;
                anyhow::ensure!(price > Decimal::ZERO, "invalid saved fill price: {}", price);
                Ok((side, price))
            })
            .transpose()
    }

    /// Return true only for the first successful PnL verification of a saved trade.
    #[cfg(test)]
    pub(crate) fn verify_trade_pnl(
        &self,
        trade: &TradeRecord,
        expected_clear_revision: u64,
    ) -> Result<bool> {
        self.verify_trades_pnl_batch(std::slice::from_ref(trade), expected_clear_revision)
            .map(|verified| !verified.is_empty())
    }

    pub(crate) fn verify_trades_pnl_batch(
        &self,
        trades: &[TradeRecord],
        expected_clear_revision: u64,
    ) -> Result<Vec<TradeRecord>> {
        if trades.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.lock_connection("verify_trade_pnl");
        let mut candidates = Vec::with_capacity(trades.len());
        {
            let mut select_scope = conn.prepare_cached(
                "SELECT symbol, COALESCE(strategy_id, '') FROM trades WHERE trade_id = ?1 AND mode = ?2 AND pnl_verified = 0",
            )?;
            for trade in trades {
                let saved: Option<(String, String)> = select_scope
                    .query_row(params![trade.trade_id, trade.mode.as_str()], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?;
                if let Some((saved_symbol, saved_strategy_id)) = saved {
                    let rev_ok = self.trade_clear_revisions.for_scope(&saved_symbol)
                        == expected_clear_revision
                        || (!saved_strategy_id.is_empty()
                            && self.trade_clear_revisions.for_scope(&saved_strategy_id)
                                == expected_clear_revision);
                    if rev_ok {
                        candidates.push((trade, saved_symbol));
                    }
                }
            }
        }
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let tx = immediate_tx(&mut conn)?;
        let mut verified = Vec::with_capacity(candidates.len());
        let mut updated_scopes = Vec::new();
        let mut verified_timestamps = Vec::with_capacity(candidates.len());
        for (trade, _) in candidates {
            let normalized_asset = trade
                .normalized_commission_asset()
                .map(str::to_ascii_uppercase);
            let updated_trade: Option<(String, DateTime<Utc>, Option<String>)> = {
                let mut statement = tx.prepare_cached(
                    "UPDATE trades SET realized_pnl = ?1, commission = ?2, commission_asset = ?3, is_maker = ?4, pnl_verified = 1 WHERE trade_id = ?5 AND mode = ?6 AND pnl_verified = 0 RETURNING symbol, timestamp, strategy_id;",
                )?;
                let mut rows = statement.query(params![
                    trade.realized_pnl.to_string(),
                    trade.commission.to_string(),
                    normalized_asset.as_deref(),
                    if trade.is_maker { 1 } else { 0 },
                    trade.trade_id,
                    trade.mode.as_str(),
                ])?;
                let saved = rows
                    .next()?
                    .map(|row| -> rusqlite::Result<_> {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                    })
                    .transpose()?;
                // Step through completion so errors after RETURNING are propagated.
                while rows.next()?.is_some() {}
                saved
            };
            if let Some((symbol, timestamp, strategy_id)) = updated_trade {
                let mut committed = trade.clone();
                committed.symbol = symbol.clone();
                if committed.strategy_id.is_none() {
                    committed.strategy_id = strategy_id.clone();
                }
                committed.commission_asset = committed
                    .normalized_commission_asset()
                    .map(str::to_ascii_uppercase);
                if !updated_scopes.contains(&symbol) {
                    updated_scopes.push(symbol.clone());
                }
                if let Some(id) = strategy_id.filter(|s| !s.is_empty()) {
                    if !updated_scopes.contains(&id) {
                        updated_scopes.push(id);
                    }
                }
                verified_timestamps.push(timestamp);
                verified.push(committed);
            }
        }
        if !verified.is_empty() {
            hourly::verify_batch_on(
                &tx,
                verified
                    .iter()
                    .zip(verified_timestamps.iter())
                    .map(|(committed, timestamp)| {
                        (
                            committed.symbol.as_str(),
                            committed.mode,
                            *timestamp,
                            committed.realized_pnl,
                            committed.quote_commission(),
                            committed.has_non_quote_commission(),
                        )
                    }),
            )?;
        }
        let _commit_guard = (!updated_scopes.is_empty()).then(|| self.begin_trade_commit());
        tx.commit()?;
        if !updated_scopes.is_empty() {
            let refs: Vec<&str> = updated_scopes.iter().map(String::as_str).collect();
            self.publish_trade_revisions(&refs);
        }
        Ok(verified)
    }

    pub fn get_recent_trades(&self, limit: usize) -> Result<Vec<TradeRecord>> {
        let conn = self.lock_read_connection("get_recent_trades");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "ORDER BY timestamp DESC, rowid DESC LIMIT ?1;"
        ))?;

        let rows = stmt.query_map(
            params![i64::try_from(limit).unwrap_or(i64::MAX)],
            trade_from_row,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub(crate) fn get_recent_trades_for_strategy(
        &self,
        strategy_id: &str,
        mode: TradingMode,
        limit: usize,
    ) -> Result<Vec<TradeRecord>> {
        let conn = self.lock_read_connection("get_recent_trades_for_strategy");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "WHERE strategy_id = ?1 AND mode = ?2 ORDER BY timestamp DESC, rowid DESC LIMIT ?3;"
        ))?;
        let rows = stmt.query_map(
            params![
                strategy_id,
                mode.as_str(),
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            trade_from_row,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    #[cfg(test)]
    pub(crate) fn get_recent_trades_for(
        &self,
        symbol: &str,
        mode: TradingMode,
        limit: usize,
    ) -> Result<Vec<TradeRecord>> {
        let conn = self.lock_read_connection("get_recent_trades_for");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "WHERE symbol = ?1 AND mode = ?2 ORDER BY timestamp DESC, rowid DESC LIMIT ?3;"
        ))?;
        let rows = stmt.query_map(
            params![
                symbol,
                mode.as_str(),
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            trade_from_row,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    #[cfg(test)]
    pub(crate) fn get_unverified_trades(
        &self,
        symbol: &str,
        mode: TradingMode,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<TradeRecord>> {
        self.get_unverified_trades_with_clear_revision(symbol, mode, limit, offset)
            .map(|(trades, _)| trades)
    }

    #[cfg(test)]
    pub(crate) fn get_unverified_trades_with_clear_revision(
        &self,
        symbol: &str,
        mode: TradingMode,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<TradeRecord>, u64)> {
        let conn = self.lock_connection("get_unverified_trades_with_clear_revision");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "WHERE symbol = ?1 AND mode = ?2 AND pnl_verified = 0 ORDER BY timestamp DESC LIMIT ?3 OFFSET ?4;"
        ))?;
        let rows = stmt.query_map(
            params![
                symbol,
                mode.as_str(),
                i64::try_from(limit).unwrap_or(i64::MAX),
                i64::try_from(offset).unwrap_or(i64::MAX),
            ],
            trade_from_row,
        )?;
        let trades = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let revision = self.trade_clear_revisions.for_scope(symbol);
        Ok((trades, revision))
    }

    pub(crate) fn get_unverified_trades_with_clear_revision_for_strategy(
        &self,
        strategy_id: &str,
        mode: TradingMode,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<TradeRecord>, u64)> {
        let conn =
            self.lock_read_connection("get_unverified_trades_with_clear_revision_for_strategy");
        let mut stmt = conn.prepare_cached(select_trades_sql!(
            "WHERE strategy_id = ?1 AND mode = ?2 AND pnl_verified = 0 ORDER BY timestamp DESC LIMIT ?3 OFFSET ?4;"
        ))?;
        let rows = stmt.query_map(
            params![
                strategy_id,
                mode.as_str(),
                i64::try_from(limit).unwrap_or(i64::MAX),
                i64::try_from(offset).unwrap_or(i64::MAX),
            ],
            trade_from_row,
        )?;
        let trades = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let revision = self.trade_clear_revisions.for_scope(strategy_id);
        Ok((trades, revision))
    }

    pub fn symbol_trade_clear_revision(&self, scope: &str) -> u64 {
        let _conn = self.lock_connection("symbol_trade_clear_revision");
        self.trade_clear_revisions.for_scope(scope)
    }
}

fn persist_inserted_trade_recovery_on(
    tx: &Connection,
    trade: &TradeRecord,
    strategy_id: &str,
    stats: &GridStats,
    pair_intent: Option<&GridOrder>,
    paper_state: Option<&(PositionInfo, AccountInfo)>,
) -> Result<()> {
    save_scoped_stats_for_strategy_on(tx, strategy_id, &trade.symbol, trade.mode, stats)?;
    if let Some((position, account)) = paper_state {
        tx.prepare_cached(
            "INSERT INTO paper_accounts (strategy_id, symbol, position_json, account_json) VALUES (?1, ?2, ?3, ?4) \
             ON CONFLICT(strategy_id) DO UPDATE SET symbol = excluded.symbol, position_json = excluded.position_json, account_json = excluded.account_json",
        )?
        .execute(params![
            strategy_id,
            trade.symbol,
            serde_json::to_string(position)?,
            serde_json::to_string(account)?
        ])?;
    }
    if let Some(intent) = pair_intent {
        let parent = intent
            .paired_client_order_id
            .as_deref()
            .context("Pair intent is missing its source order")?;
        tx.prepare_cached(
            "INSERT INTO pair_intents (parent_client_order_id, symbol, mode, order_json, created_at, strategy_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
        )?
        .execute(params![
            parent,
            trade.symbol,
            trade.mode.as_str(),
            serde_json::to_string(intent)?,
            super::format_sqlite_timestamp(Utc::now()),
            strategy_id,
        ])?;
    }
    Ok(())
}

fn parse_order_side(side: &str) -> Result<OrderSide> {
    OrderSide::from_exchange_str(side).with_context(|| format!("Invalid order side: {}", side))
}

fn has_recorded_order_on(
    conn: &Connection,
    client_order_id: &str,
    mode: TradingMode,
) -> Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM trades WHERE client_order_id = ?1 AND mode = ?2)
             OR EXISTS(SELECT 1 FROM cleared_trade_ids WHERE client_order_id = ?1 AND mode = ?2);",
    )?;
    Ok(stmt.query_row(params![client_order_id, mode.as_str()], |row| row.get(0))?)
}

fn insert_trade_on(conn: &Connection, trade: &TradeRecord, strategy_id: &str) -> Result<bool> {
    let cleared: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM cleared_trade_ids WHERE trade_id = ?1)
                 OR EXISTS(SELECT 1 FROM cleared_trade_ids WHERE client_order_id = ?2 AND mode = ?3);",
        )?
        .query_row(
            params![trade.trade_id, trade.client_order_id, trade.mode.as_str()],
            |row| row.get(0),
        )?;
    if cleared {
        return Ok(false);
    }
    let normalized_asset = trade
        .normalized_commission_asset()
        .map(str::to_ascii_uppercase);
    let strategy_type = trade.strategy_type.unwrap_or(StrategyType::Grid);
    let inserted = conn
        .prepare_cached(
            r#"
            INSERT OR IGNORE INTO trades (
                trade_id, client_order_id, symbol, mode, side, price, quantity,
                amount_usdc, realized_pnl, commission, pnl_verified, is_maker, timestamp, note,
                stats_hour, commission_asset, strategy_id, strategy_type, position_side
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19);
            "#,
        )?
        .execute(params![
            trade.trade_id,
            trade.client_order_id,
            trade.symbol,
            trade.mode.as_str(),
            trade.side.as_str(),
            trade.price.to_string(),
            trade.quantity.to_string(),
            trade.amount_usdc.to_string(),
            trade.realized_pnl.to_string(),
            trade.commission.to_string(),
            if trade.pnl_verified { 1 } else { 0 },
            if trade.is_maker { 1 } else { 0 },
            super::format_sqlite_timestamp(trade.timestamp),
            trade.note,
            hourly::hour(trade.timestamp),
            normalized_asset.as_deref(),
            strategy_id,
            strategy_type.as_str(),
            trade.position_side.as_deref(),
        ])
        .context("Failed to insert trade into SQLite database")?;
    if inserted == 1 {
        hourly::insert_on(conn, trade)?;
    }
    Ok(inserted == 1)
}

fn trade_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TradeRecord> {
    let side_raw: String = row.get(3)?;
    let side = OrderSide::from_exchange_str(&side_raw).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            3,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid order side in trades table: {side_raw}"),
            )),
        )
    })?;
    let symbol: String = row.get(2)?;
    let commission_asset = row
        .get::<_, Option<String>>(14)?
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| {
            !s.is_empty() && crate::types::quote_asset(&symbol).is_none_or(|quote| s != quote)
        });
    let strategy_id = row
        .get::<_, Option<String>>(15)?
        .filter(|s| !s.trim().is_empty());
    let strategy_type = row
        .get::<_, Option<String>>(16)?
        .as_deref()
        .and_then(|s| StrategyType::from_db(s).ok());
    let position_side = row
        .get::<_, Option<String>>(17)?
        .filter(|s| !s.trim().is_empty());
    Ok(TradeRecord {
        trade_id: row.get(0)?,
        client_order_id: row.get(1)?,
        symbol,
        strategy_id,
        strategy_type,
        position_side,
        mode: TradingMode::from_db(&row.get::<_, String>(13)?),
        side,
        price: decimal_col(row, 4)?,
        quantity: decimal_col(row, 5)?,
        amount_usdc: decimal_col(row, 6)?,
        realized_pnl: decimal_col(row, 7)?,
        commission: decimal_col(row, 8)?,
        commission_asset,
        pnl_verified: row.get::<_, i32>(9)? != 0,
        is_maker: row.get::<_, i32>(10)? != 0,
        timestamp: row.get(11)?,
        note: row.get(12)?,
    })
}
