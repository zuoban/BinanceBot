use super::{
    config_runtime::{resolve_strategy_id_for_symbol_on, save_strategy_status_on},
    immediate_tx,
    migrations::has_legacy_paper_history_on,
    Database,
};
use crate::sync_ext::MutexUnpoisonedExt;
use crate::types::{AccountInfo, BotStatus, PositionInfo, TradingMode, PAPER_INITIAL_BALANCE};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

struct Contribution {
    asset: String,
    wallet_delta: Decimal,
    unrealized_pnl: Decimal,
    position_margin: Decimal,
    size: Decimal,
    entry_price: Decimal,
    mark_backed: bool,
    open_valuation_time: Option<DateTime<Utc>>,
    update_time: DateTime<Utc>,
    committed: bool,
}

fn open_valuation_time(position: &PositionInfo, account: &AccountInfo) -> Option<DateTime<Utc>> {
    (!position.size.is_zero()).then(|| {
        position
            .update_time
            .unwrap_or(account.update_time)
            .min(account.update_time)
    })
}

fn add_or_saturate(acc: &mut Decimal, delta: Decimal, saturated: &mut bool) {
    match acc.checked_add(delta) {
        Some(next) => *acc = next,
        None => {
            *acc = acc.saturating_add(delta);
            *saturated = true;
        }
    }
}

impl Contribution {
    fn new(position: &PositionInfo, account: &AccountInfo, committed: bool) -> Self {
        let mut contribution = Self {
            asset: account.asset.clone(),
            wallet_delta: Decimal::ZERO,
            unrealized_pnl: Decimal::ZERO,
            position_margin: Decimal::ZERO,
            size: Decimal::ZERO,
            mark_backed: false,
            entry_price: Decimal::ZERO,
            open_valuation_time: None,
            update_time: account.update_time,
            committed,
        };
        contribution.refresh(position, account, committed);
        contribution
    }

    fn refresh(&mut self, position: &PositionInfo, account: &AccountInfo, committed: bool) {
        self.wallet_delta = account
            .total_wallet_balance
            .saturating_sub(PAPER_INITIAL_BALANCE);
        self.unrealized_pnl = position.unrealized_pnl;
        self.position_margin = position.position_margin();
        self.size = position.size;
        self.entry_price = position.entry_price;
        self.mark_backed = position.mark_price > Decimal::ZERO;
        // Paper valuation timestamps live on the local account in older states.
        self.open_valuation_time = open_valuation_time(position, account);
        self.update_time = account.update_time;
        self.committed |= committed;
    }

    fn holdings_match(&self, position: &PositionInfo, account: &AccountInfo) -> bool {
        self.wallet_delta
            == account
                .total_wallet_balance
                .saturating_sub(PAPER_INITIAL_BALANCE)
            && self.size == position.size
            && self.entry_price == position.entry_price
    }

    fn accepts_valuation(&self, position: &PositionInfo, account: &AccountInfo) -> bool {
        let matching_holdings = self.holdings_match(position, account);
        // A snapshot captured before a newer transaction cannot roll its wallet
        // or holdings back after that transaction has published its contribution.
        if self.committed && !matching_holdings {
            return false;
        }
        if !self.mark_backed && position.mark_price > Decimal::ZERO && matching_holdings {
            return true;
        }
        account.update_time >= self.update_time
            && self.open_valuation_time.is_none_or(|previous| {
                position.update_time.unwrap_or(account.update_time) >= previous
            })
    }

    fn is_unchanged(&self, position: &PositionInfo, account: &AccountInfo) -> bool {
        let open_time = open_valuation_time(position, account);
        self.asset == account.asset
            && self.holdings_match(position, account)
            && self.mark_backed == (position.mark_price > Decimal::ZERO)
            && self.unrealized_pnl == position.unrealized_pnl
            && self.position_margin == position.position_margin()
            && self.open_valuation_time == open_time
            && self.update_time == account.update_time
    }
}

#[derive(Default)]
struct AssetLedger {
    wallet_delta: Decimal,
    unrealized_pnl: Decimal,
    position_margin: Decimal,
    saturated: bool,
    open_valuation_times: BTreeMap<DateTime<Utc>, usize>,
    latest_update: DateTime<Utc>,
}

impl AssetLedger {
    fn remove(&mut self, contribution: &Contribution) {
        match (
            self.wallet_delta.checked_sub(contribution.wallet_delta),
            self.unrealized_pnl.checked_sub(contribution.unrealized_pnl),
            self.position_margin
                .checked_sub(contribution.position_margin),
        ) {
            (Some(wallet), Some(pnl), Some(margin)) if !self.saturated => {
                self.wallet_delta = wallet;
                self.unrealized_pnl = pnl;
                self.position_margin = margin;
            }
            _ => {
                self.saturated = true;
            }
        }
        if let Some(time) = contribution.open_valuation_time {
            if let Some(count) = self.open_valuation_times.get_mut(&time) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.open_valuation_times.remove(&time);
                }
            }
        }
    }

    fn add(&mut self, contribution: &Contribution) {
        match (
            self.wallet_delta.checked_add(contribution.wallet_delta),
            self.unrealized_pnl.checked_add(contribution.unrealized_pnl),
            self.position_margin
                .checked_add(contribution.position_margin),
        ) {
            (Some(wallet), Some(pnl), Some(margin)) if !self.saturated => {
                self.wallet_delta = wallet;
                self.unrealized_pnl = pnl;
                self.position_margin = margin;
            }
            _ => {
                self.saturated = true;
            }
        }
        if let Some(time) = contribution.open_valuation_time {
            *self.open_valuation_times.entry(time).or_default() += 1;
        }
        self.latest_update = self.latest_update.max(contribution.update_time);
    }

    fn recompute<'a>(&mut self, contributions: impl Iterator<Item = &'a Contribution>) {
        let mut wallet = Decimal::ZERO;
        let mut pnl = Decimal::ZERO;
        let mut margin = Decimal::ZERO;
        let mut saturated = false;
        for item in contributions {
            add_or_saturate(&mut wallet, item.wallet_delta, &mut saturated);
            add_or_saturate(&mut pnl, item.unrealized_pnl, &mut saturated);
            add_or_saturate(&mut margin, item.position_margin, &mut saturated);
        }
        self.wallet_delta = wallet;
        self.unrealized_pnl = pnl;
        self.position_margin = margin;
        self.saturated = saturated;
    }

    fn account(&self, asset: &str, initial_balance: Decimal) -> AccountInfo {
        let total_wallet_balance = initial_balance.saturating_add(self.wallet_delta);
        let margin_balance = total_wallet_balance.saturating_add(self.unrealized_pnl);
        AccountInfo {
            asset: asset.to_owned(),
            total_wallet_balance,
            available_balance: margin_balance.saturating_sub(self.position_margin),
            margin_balance,
            unrealized_profit: self.unrealized_pnl,
            update_time: self
                .open_valuation_times
                .first_key_value()
                .map(|(time, _)| *time)
                .unwrap_or(self.latest_update),
        }
    }
}

/// Compact process-local contributions; trade history is never the balance source.
pub(super) struct PaperLedger {
    initial_balance: Decimal,
    strategies: BTreeMap<String, Contribution>,
    assets: HashMap<String, AssetLedger>,
    unresolved_legacy: HashMap<String, BTreeMap<String, String>>,
}

impl Default for PaperLedger {
    fn default() -> Self {
        Self {
            initial_balance: PAPER_INITIAL_BALANCE,
            strategies: BTreeMap::new(),
            assets: HashMap::new(),
            unresolved_legacy: HashMap::new(),
        }
    }
}

impl PaperLedger {
    pub(super) fn set_initial_balance(&mut self, initial_balance: Decimal) {
        self.initial_balance = initial_balance;
    }

    pub(super) fn load(conn: &Connection) -> Result<Self> {
        let mut ledger = Self::default();
        if let Some(config) = super::config_runtime::load_config_on(conn)? {
            ledger.initial_balance = config.effective_paper_initial_balance();
        }
        let mut accounts = conn.prepare(
            "SELECT strategy_id, symbol, position_json, account_json FROM paper_accounts",
        )?;
        let mut rows = accounts.query([])?;
        while let Some(row) = rows.next()? {
            let raw_id: String = row.get(0)?;
            let symbol: String = row.get(1)?;
            let strategy_id = if raw_id.is_empty() {
                resolve_strategy_id_for_symbol_on(conn, &symbol)
            } else {
                raw_id
            };
            let position: PositionInfo = serde_json::from_str(&row.get::<_, String>(2)?)
                .with_context(|| format!("Invalid paper position for {symbol}"))?;
            let account: AccountInfo = serde_json::from_str(&row.get::<_, String>(3)?)
                .with_context(|| format!("Invalid paper account for {symbol}"))?;
            anyhow::ensure!(
                !account.asset.is_empty(),
                "Missing paper asset for {symbol}"
            );
            ledger.publish(&strategy_id, &position, &account, true);
        }
        let mut legacy = conn.prepare(
            "SELECT COALESCE(NULLIF(strategy_id, ''), symbol), symbol FROM trades WHERE mode IN ('PAPER', 'UNKNOWN') \
             UNION SELECT COALESCE(NULLIF(strategy_id, ''), symbol), symbol FROM execution_frontiers WHERE mode IN ('PAPER', 'UNKNOWN') \
             UNION SELECT COALESCE(NULLIF(strategy_id, ''), symbol), symbol FROM cleared_pair_openings WHERE mode IN ('PAPER', 'UNKNOWN')",
        )?;
        let mut rows = legacy.query([])?;
        while let Some(row) = rows.next()? {
            let scope: String = row.get(0)?;
            let symbol: String = row.get(1)?;
            let resolved = if scope == symbol {
                resolve_strategy_id_for_symbol_on(conn, &symbol)
            } else {
                scope
            };
            ledger.record_legacy_for(&resolved, &symbol);
        }
        Ok(ledger)
    }

    pub(super) fn record_legacy_for(&mut self, strategy_id: &str, symbol: &str) {
        // An already registered in-process baseline remains known even when a
        // caller records analysis-only trade history without a state update.
        // A fresh process still rejects that history unless a durable row exists.
        if self.strategies.contains_key(strategy_id) {
            return;
        }
        let asset = crate::types::quote_asset(symbol).unwrap_or(symbol);
        self.unresolved_legacy
            .entry(asset.to_owned())
            .or_default()
            .insert(strategy_id.to_owned(), symbol.to_owned());
    }

    pub(super) fn commit(
        &mut self,
        strategy_id: &str,
        symbol: &str,
        position: &PositionInfo,
        account: &AccountInfo,
    ) {
        let asset = crate::types::quote_asset(symbol).unwrap_or(symbol);
        if let Some(unresolved) = self.unresolved_legacy.get_mut(asset) {
            unresolved.remove(strategy_id);
            unresolved.retain(|_, sym| sym != symbol);
            if unresolved.is_empty() {
                self.unresolved_legacy.remove(asset);
            }
        }
        self.publish(strategy_id, position, account, true);
    }

    fn publish(
        &mut self,
        strategy_id: &str,
        position: &PositionInfo,
        account: &AccountInfo,
        committed: bool,
    ) {
        if let Some(previous) = self.strategies.get_mut(strategy_id) {
            if !committed
                && (!previous.accepts_valuation(position, account)
                    || previous.is_unchanged(position, account))
            {
                return;
            }
            if let Some(totals) = self.assets.get_mut(&previous.asset) {
                totals.remove(previous);
                if previous.asset == account.asset {
                    previous.refresh(position, account, committed);
                    totals.add(previous);
                    return;
                }
            }
            previous.asset.clone_from(&account.asset);
            previous.refresh(position, account, committed);
            if let Some(totals) = self.assets.get_mut(account.asset.as_str()) {
                totals.add(previous);
            } else {
                self.assets
                    .entry(account.asset.clone())
                    .or_default()
                    .add(previous);
            }
            return;
        }
        let contribution = Contribution::new(position, account, committed);
        if let Some(totals) = self.assets.get_mut(account.asset.as_str()) {
            totals.add(&contribution);
        } else {
            self.assets
                .entry(account.asset.clone())
                .or_default()
                .add(&contribution);
        }
        self.strategies.insert(strategy_id.to_owned(), contribution);
    }

    fn shared(
        &mut self,
        strategy_id: &str,
        symbol: &str,
        position: &PositionInfo,
        account: &AccountInfo,
    ) -> Result<AccountInfo> {
        anyhow::ensure!(
            !account.asset.is_empty(),
            "Missing paper asset for {symbol}"
        );
        if let Some((_, first_unresolved)) = self
            .unresolved_legacy
            .get(&account.asset)
            .and_then(|unresolved| unresolved.iter().next())
        {
            anyhow::bail!(
                "旧模拟盘状态无法从成交历史可靠恢复：{first_unresolved}，请先人工核对并迁移仓位和余额"
            );
        }
        self.publish(strategy_id, position, account, false);
        if !self.assets.contains_key(account.asset.as_str()) {
            self.assets
                .insert(account.asset.clone(), Default::default());
        }
        let Some(totals) = self.assets.get_mut(account.asset.as_str()) else {
            unreachable!("asset entry initialized");
        };
        if totals.saturated {
            totals.recompute(
                self.strategies
                    .values()
                    .filter(|item| item.asset == account.asset),
            );
        }
        Ok(totals.account(&account.asset, self.initial_balance))
    }
}

impl Database {
    /// Publish one committed local subledger's valuation and return its shared wallet.
    /// The same Database owns the cache; steady-state publication never queries SQLite.
    pub(crate) fn shared_paper_account_for_strategy(
        &self,
        strategy_id: &str,
        symbol: &str,
        position: &PositionInfo,
        account: &AccountInfo,
    ) -> Result<AccountInfo> {
        {
            let mut ledger = self.paper_ledger.lock_unpoisoned();
            if let Some(ledger) = ledger.as_mut() {
                return ledger.shared(strategy_id, symbol, position, account);
            }
        }
        // Writers hold `conn` until after updating `paper_ledger`, so loading all
        // committed rows under `conn` -> `paper_ledger` is atomic with their commits.
        let conn = self.lock_connection("shared_paper_account");
        let mut ledger = self.paper_ledger.lock_unpoisoned();
        let ledger = match ledger.as_mut() {
            Some(existing) => existing,
            None => ledger.insert(PaperLedger::load(&conn)?),
        };
        ledger.shared(strategy_id, symbol, position, account)
    }

    #[cfg(test)]
    pub(crate) fn shared_paper_account(
        &self,
        symbol: &str,
        position: &PositionInfo,
        account: &AccountInfo,
    ) -> Result<AccountInfo> {
        let strategy_id = {
            let conn = self.lock_read_connection("resolve_paper_strategy");
            resolve_strategy_id_for_symbol_on(&conn, symbol)
        };
        self.shared_paper_account_for_strategy(&strategy_id, symbol, position, account)
    }

    /// Pre-load the shared paper ledger on a blocking thread so later runtime
    /// transitions from Live to Paper never touch SQLite on Tokio worker threads.
    pub(crate) fn warm_paper_ledger(&self) {
        if self.paper_ledger.lock_unpoisoned().is_some() {
            return;
        }
        let conn = self.lock_connection("warm_paper_ledger");
        let mut ledger = self.paper_ledger.lock_unpoisoned();
        if ledger.is_none() {
            if let Ok(loaded) = PaperLedger::load(&conn) {
                *ledger = Some(loaded);
            }
        }
    }

    pub(crate) fn load_paper_state_for_strategy(
        &self,
        strategy_id: &str,
        symbol: &str,
    ) -> Result<Option<(PositionInfo, AccountInfo)>> {
        let conn = self.lock_read_connection("load_paper_state_for_strategy");
        let saved: Option<(String, String)> = conn
            .prepare_cached(
                "SELECT position_json, account_json FROM paper_accounts WHERE strategy_id = ?1",
            )?
            .query_row(params![strategy_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        if let Some((position, account)) = saved {
            return Ok(Some((
                serde_json::from_str(&position)?,
                serde_json::from_str(&account)?,
            )));
        }
        // Older versions never stored the account. Cleared history and earlier
        // restarts make replay ambiguous, so do not invent a balance or position.
        let legacy = has_legacy_paper_history_for_strategy_on(&conn, strategy_id)?;
        anyhow::ensure!(
            !legacy,
            "旧模拟盘状态无法从成交历史可靠恢复：{}，请先人工核对并迁移仓位和余额",
            symbol
        );
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn load_paper_state(
        &self,
        symbol: &str,
    ) -> Result<Option<(PositionInfo, AccountInfo)>> {
        let conn = self.lock_read_connection("load_paper_state");
        let saved: Option<(String, String)> = conn
            .prepare_cached(
                "SELECT position_json, account_json FROM paper_accounts WHERE symbol = ?1 ORDER BY rowid DESC LIMIT 1",
            )?
            .query_row(params![symbol], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        if let Some((position, account)) = saved {
            return Ok(Some((
                serde_json::from_str(&position)?,
                serde_json::from_str(&account)?,
            )));
        }
        let legacy = has_legacy_paper_history_on(&conn, symbol)?;
        anyhow::ensure!(
            !legacy,
            "旧模拟盘状态无法从成交历史可靠恢复：{}，请先人工核对并迁移仓位和余额",
            symbol
        );
        Ok(None)
    }

    /// Explicitly establish a new paper baseline; this cannot recover old holdings.
    pub fn initialize_legacy_paper_account(&self, symbol: &str) -> Result<()> {
        let mut conn = self.lock_connection("initialize_legacy_paper_account");
        let tx = immediate_tx(&mut conn)?;
        let strategy_id = resolve_strategy_id_for_symbol_on(&tx, symbol);
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM paper_accounts WHERE strategy_id = ?1 OR symbol = ?2)",
            params![strategy_id, symbol],
            |row| row.get(0),
        )?;
        anyhow::ensure!(!exists, "该交易对已有模拟盘状态，拒绝覆盖");
        anyhow::ensure!(
            has_legacy_paper_history_on(&tx, symbol)?,
            "该交易对没有需要迁移的旧模拟盘记录"
        );
        let position = PositionInfo {
            symbol: symbol.to_string(),
            ..PositionInfo::default()
        };
        let account = AccountInfo::initial_paper(symbol, Some(Utc::now()));
        tx.execute(
            "INSERT INTO paper_accounts (strategy_id, symbol, position_json, account_json) VALUES (?1, ?2, ?3, ?4)",
            params![
                strategy_id,
                symbol,
                serde_json::to_string(&position)?,
                serde_json::to_string(&account)?
            ],
        )?;
        save_strategy_status_on(
            &tx,
            &strategy_id,
            symbol,
            TradingMode::Paper,
            BotStatus::Paused,
        )?;
        tx.commit()?;
        if let Some(ledger) = self.paper_ledger.lock_unpoisoned().as_mut() {
            ledger.commit(&strategy_id, symbol, &position, &account);
        }
        Ok(())
    }
}

fn has_legacy_paper_history_for_strategy_on(conn: &Connection, strategy_id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM trades WHERE strategy_id = ?1 AND mode IN ('PAPER', 'UNKNOWN')) \
             OR EXISTS(SELECT 1 FROM execution_frontiers WHERE strategy_id = ?1 AND mode IN ('PAPER', 'UNKNOWN')) \
             OR EXISTS(SELECT 1 FROM cleared_pair_openings WHERE strategy_id = ?1 AND mode IN ('PAPER', 'UNKNOWN'))",
        )?
        .query_row(params![strategy_id], |row| row.get(0))?)
}
