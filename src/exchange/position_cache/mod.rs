use super::cache_entries::{CacheEntries, ENTRY_WAIT};
use super::model::{HedgeSymbolPositions, HEDGE_MODE_REQUIRED_ERROR};
use super::{BinanceFuturesClient, BinancePositionRisk};
use crate::sync_ext::MutexUnpoisonedExt;
use anyhow::Result;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_AGE: Duration = Duration::from_secs(1);
const HEDGE_MODE_CACHE_TTL: Duration = Duration::from_secs(10);

#[derive(Clone)]
enum CachedSymbolPosition {
    Hedge(Box<HedgeSymbolPositions>, Instant),
    InvalidMode,
}

struct PositionSnapshot {
    positions: HashMap<String, CachedSymbolPosition>,
    received_instant: Instant,
    cached_at: Instant,
}

impl PositionSnapshot {
    fn normalized_key(symbol: &str) -> std::borrow::Cow<'_, str> {
        if symbol.bytes().any(|b| b.is_ascii_lowercase()) {
            std::borrow::Cow::Owned(symbol.to_ascii_uppercase())
        } else {
            std::borrow::Cow::Borrowed(symbol)
        }
    }

    fn from_vec(list: Vec<BinancePositionRisk>, received_instant: Instant) -> Self {
        let mut positions = HashMap::with_capacity(list.len());
        for position in list {
            let key = position.symbol.to_ascii_uppercase();
            let side = position.position_side.as_deref();
            match (positions.entry(key), side) {
                (Entry::Vacant(entry), Some("LONG")) => {
                    entry.insert(CachedSymbolPosition::Hedge(
                        Box::new(HedgeSymbolPositions {
                            long: Some(position),
                            short: None,
                        }),
                        received_instant,
                    ));
                }
                (Entry::Vacant(entry), Some("SHORT")) => {
                    entry.insert(CachedSymbolPosition::Hedge(
                        Box::new(HedgeSymbolPositions {
                            long: None,
                            short: Some(position),
                        }),
                        received_instant,
                    ));
                }
                (Entry::Vacant(entry), _) => {
                    entry.insert(CachedSymbolPosition::InvalidMode);
                }
                (Entry::Occupied(mut entry), Some("LONG")) => {
                    if let CachedSymbolPosition::Hedge(legs, _) = entry.get_mut() {
                        if legs.long.is_none() {
                            legs.long = Some(position);
                            continue;
                        }
                    }
                    entry.insert(CachedSymbolPosition::InvalidMode);
                }
                (Entry::Occupied(mut entry), Some("SHORT")) => {
                    if let CachedSymbolPosition::Hedge(legs, _) = entry.get_mut() {
                        if legs.short.is_none() {
                            legs.short = Some(position);
                            continue;
                        }
                    }
                    entry.insert(CachedSymbolPosition::InvalidMode);
                }
                (Entry::Occupied(mut entry), _) => {
                    entry.insert(CachedSymbolPosition::InvalidMode);
                }
            }
        }
        Self {
            positions,
            received_instant,
            cached_at: Instant::now(),
        }
    }

    #[cfg(test)]
    fn lookup_leg(&self, symbol: &str, leg: &str) -> Result<Option<BinancePositionRisk>> {
        Ok(self
            .lookup_leg_cached(symbol, leg)?
            .and_then(|(pos, _)| pos))
    }

    fn lookup_symbol_cached(
        &self,
        symbol: &str,
    ) -> Result<Option<(HedgeSymbolPositions, Instant)>> {
        let key = Self::normalized_key(symbol);
        match self.positions.get(key.as_ref()) {
            None => Ok(None),
            Some(CachedSymbolPosition::Hedge(legs, at)) => Ok(Some((legs.as_ref().clone(), *at))),
            Some(CachedSymbolPosition::InvalidMode) => anyhow::bail!(HEDGE_MODE_REQUIRED_ERROR),
        }
    }

    #[cfg(test)]
    fn lookup_leg_cached(
        &self,
        symbol: &str,
        leg: &str,
    ) -> Result<Option<(Option<BinancePositionRisk>, Instant)>> {
        Ok(self
            .lookup_symbol_cached(symbol)?
            .map(|(legs, at)| (legs.for_leg(leg).cloned(), at)))
    }

    fn insert_cached(&mut self, symbol: &str, value: CachedSymbolPosition) {
        match self.positions.entry(symbol.to_ascii_uppercase()) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(mut entry) if matches!(value, CachedSymbolPosition::InvalidMode) => {
                entry.insert(CachedSymbolPosition::InvalidMode);
            }
            Entry::Occupied(_) => {}
        }
    }
}

#[derive(Default)]
pub(crate) struct PositionCache {
    entries: CacheEntries<[u8; 32], PositionSnapshot>,
    hedge_modes: Mutex<HashMap<[u8; 32], (bool, Instant)>>,
}

impl PositionCache {
    pub(crate) fn invalidate(&self, client: &BinanceFuturesClient) {
        let key = client.account_cache_key();
        self.entries.retire(&key);
        self.hedge_modes.lock_unpoisoned().remove(&key);
    }

    pub(crate) async fn verify_hedge_mode(
        &self,
        client: &BinanceFuturesClient,
        critical: bool,
    ) -> Result<bool> {
        let key = client.account_cache_key();
        if !critical {
            if let Some(&(dual, checked_at)) = self.hedge_modes.lock_unpoisoned().get(&key) {
                if dual && checked_at.elapsed() < HEDGE_MODE_CACHE_TTL {
                    return Ok(true);
                }
            }
        }
        let result = if critical {
            client.get_position_mode().await
        } else {
            client.get_position_mode_for_periodic_sync().await
        };
        let mut guard = self.hedge_modes.lock_unpoisoned();
        match result {
            Ok(true) => {
                guard.insert(key, (true, Instant::now()));
                Ok(true)
            }
            Ok(false) => {
                guard.remove(&key);
                Ok(false)
            }
            Err(error) => {
                guard.remove(&key);
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn refresh_critical(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
        position_side: &str,
    ) -> Result<(Option<BinancePositionRisk>, Instant)> {
        let (legs, instant) = self.refresh_symbol_legs_critical(client, symbol).await?;
        Ok((legs.for_leg(position_side).cloned(), instant))
    }

    pub(crate) async fn refresh_symbol_legs_critical(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
    ) -> Result<(HedgeSymbolPositions, Instant)> {
        let key = client.account_cache_key();
        self.entries
            .refresh_critical(&key, || async {
                let requested_instant = Instant::now();
                let legs = client.get_symbol_hedge_positions(symbol).await?;
                Ok((legs, requested_instant))
            })
            .await
    }

    #[cfg(test)]
    pub(crate) async fn get(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
        position_side: &str,
    ) -> Result<(Option<BinancePositionRisk>, Instant)> {
        let (legs, instant) = self.get_symbol_legs(client, symbol).await?;
        Ok((legs.for_leg(position_side).cloned(), instant))
    }

    pub(crate) async fn get_symbol_legs(
        &self,
        client: &BinanceFuturesClient,
        symbol: &str,
    ) -> Result<(HedgeSymbolPositions, Instant)> {
        let key = client.account_cache_key();
        loop {
            let (epoch, entry, (bulk_instant, resolved)) = self
                .entries
                .get_or_fetch(
                    &key,
                    "position",
                    |snapshot| snapshot.cached_at.elapsed() < MAX_AGE,
                    || async {
                        let requested_instant = Instant::now();
                        let positions = client.get_all_positions().await?;
                        Ok(PositionSnapshot::from_vec(positions, requested_instant))
                    },
                    |snapshot| {
                        (
                            snapshot.received_instant,
                            snapshot.lookup_symbol_cached(symbol),
                        )
                    },
                )
                .await?;
            if let Some((legs, received_instant)) = resolved? {
                return Ok((legs, received_instant));
            }

            // A missing symbol is unknown, not a flat position. Query the
            // symbol-specific endpoint on Normal budget and cache the result.
            let requested_instant = Instant::now();
            let fetched = client
                .get_symbol_hedge_positions_for_periodic_sync(symbol)
                .await;
            if !self.entries.is_current(&key, epoch, &entry) {
                continue;
            }
            let cached_value = match &fetched {
                Ok(legs) => Some(CachedSymbolPosition::Hedge(
                    Box::new(legs.clone()),
                    requested_instant,
                )),
                Err(err) if err.to_string() == HEDGE_MODE_REQUIRED_ERROR => {
                    Some(CachedSymbolPosition::InvalidMode)
                }
                Err(_) => None,
            };
            if let Some(value) = cached_value {
                if let Ok(mut cached) = tokio::time::timeout(ENTRY_WAIT, entry.lock()).await {
                    if self.entries.is_current(&key, epoch, &entry) {
                        if let Some(snapshot) = cached.snapshot.as_mut() {
                            if snapshot.received_instant == bulk_instant
                                && requested_instant.elapsed() < MAX_AGE
                            {
                                snapshot.insert_cached(symbol, value);
                            }
                        }
                    }
                }
            }
            let legs = fetched?;
            if !self.entries.is_current(&key, epoch, &entry) {
                continue;
            }
            return Ok((legs, requested_instant));
        }
    }
}

#[cfg(test)]
mod tests;
