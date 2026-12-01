use super::{
    send_ws_pong, upstream_ws_config, WS_CONNECT_TIMEOUT, WS_PONG_WRITE_TIMEOUT,
    WS_READ_IDLE_TIMEOUT,
};
use crate::exchange::BinanceFuturesClient;
use crate::sync_ext::MutexUnpoisonedExt;
use crate::types::{kline_interval_duration_ms, KlineBar};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, watch, Mutex as AsyncMutex, Notify, Semaphore};
use tokio::time::sleep;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

const DEFAULT_WS_BASE_URL: &str = "wss://fstream.binance.com";
const MAX_KLINE_RING_CAPACITY: usize = 500;
const MAX_WARMUP_CONCURRENCY: usize = 4;
const MAX_SUBSCRIBE_BATCH: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct KlineSubscriptionKey {
    pub(crate) symbol: String,
    pub(crate) interval: String,
}

impl KlineSubscriptionKey {
    pub(crate) fn new(symbol: &str, interval: &str) -> Self {
        Self {
            symbol: symbol.trim().to_ascii_uppercase(),
            interval: interval.trim().to_string(),
        }
    }

    #[must_use]
    pub(crate) fn stream_name(&self) -> String {
        format!(
            "{}@kline_{}",
            self.symbol.to_ascii_lowercase(),
            self.interval
        )
    }
}

struct StreamBucket {
    ring: VecDeque<KlineBar>,
    last_closed_open_time_ms: Option<i64>,
    warmed: bool,
    warmup_in_flight: bool,
    warmup_wait: Arc<Notify>,
    warmup_clients: Vec<Arc<BinanceFuturesClient>>,
    bar_tx: broadcast::Sender<KlineBar>,
    subscribers: usize,
}

impl StreamBucket {
    fn new(client: Option<Arc<BinanceFuturesClient>>) -> Self {
        let (bar_tx, _) = broadcast::channel(128);
        let warmup_clients = client.into_iter().collect();
        Self {
            ring: VecDeque::with_capacity(MAX_KLINE_RING_CAPACITY),
            last_closed_open_time_ms: None,
            warmed: false,
            warmup_in_flight: false,
            warmup_wait: Arc::new(Notify::new()),
            warmup_clients,
            bar_tx,
            subscribers: 0,
        }
    }

    fn ingest_closed_bar(&mut self, mut bar: KlineBar) -> bool {
        if !bar.is_closed {
            return false;
        }
        if self
            .last_closed_open_time_ms
            .is_some_and(|prev| bar.open_time_ms <= prev)
        {
            return false;
        }
        bar.is_closed = true;
        self.last_closed_open_time_ms = Some(bar.open_time_ms);
        if self.ring.len() >= MAX_KLINE_RING_CAPACITY {
            self.ring.pop_front();
        }
        self.ring.push_back(bar.clone());
        let _ = self.bar_tx.send(bar);
        true
    }
}

struct SlotEntry {
    key: KlineSubscriptionKey,
}

#[derive(Default)]
struct HubState {
    slots: HashMap<u64, SlotEntry>,
    buckets: BTreeMap<KlineSubscriptionKey, StreamBucket>,
    next_slot_id: u64,
    worker_running: bool,
}

impl HubState {
    fn desired_keys(&self) -> BTreeSet<KlineSubscriptionKey> {
        self.buckets
            .iter()
            .filter(|(key, bucket)| {
                bucket.subscribers > 0 && !key.symbol.is_empty() && !key.interval.is_empty()
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn attach_slot(
        &mut self,
        slot_id: u64,
        key: KlineSubscriptionKey,
        client: Option<Arc<BinanceFuturesClient>>,
    ) -> broadcast::Receiver<KlineBar> {
        let bucket = self
            .buckets
            .entry(key.clone())
            .or_insert_with(|| StreamBucket::new(client.clone()));
        if let Some(c) = client {
            if !bucket
                .warmup_clients
                .iter()
                .any(|existing| existing.market_cache_key() == c.market_cache_key())
            {
                bucket.warmup_clients.push(c);
            }
        }
        bucket.subscribers = bucket.subscribers.saturating_add(1);
        let rx = bucket.bar_tx.subscribe();
        self.slots.insert(slot_id, SlotEntry { key });
        rx
    }

    fn detach_slot(&mut self, slot_id: u64) -> bool {
        let Some(removed) = self.slots.remove(&slot_id) else {
            return false;
        };
        if let Some(bucket) = self.buckets.get_mut(&removed.key) {
            bucket.subscribers = bucket.subscribers.saturating_sub(1);
            if bucket.subscribers == 0 {
                self.buckets.remove(&removed.key);
                return true;
            }
        }
        false
    }
}

struct HubInner {
    state: std::sync::Mutex<HubState>,
    gap_fill_lock: AsyncMutex<()>,
    notify_tx: watch::Sender<u64>,
    warmup_semaphore: Arc<Semaphore>,
    ws_base_url: String,
    read_timeout: Duration,
}

impl HubInner {
    fn bump_notify(&self) {
        self.notify_tx.send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    fn desired_keys(&self) -> BTreeSet<KlineSubscriptionKey> {
        self.state.lock_unpoisoned().desired_keys()
    }

    fn last_closed_and_client(
        &self,
        key: &KlineSubscriptionKey,
    ) -> (Option<i64>, Option<Arc<BinanceFuturesClient>>) {
        let state = self.state.lock_unpoisoned();
        let Some(bucket) = state.buckets.get(key) else {
            return (None, None);
        };
        (
            bucket.last_closed_open_time_ms,
            bucket.warmup_clients.first().cloned(),
        )
    }

    async fn ensure_warmed(
        &self,
        key: &KlineSubscriptionKey,
        client: &BinanceFuturesClient,
        limit: usize,
    ) -> anyhow::Result<Vec<KlineBar>> {
        loop {
            let (already_warmed, cached, in_flight, notify) = {
                let mut state = self.state.lock_unpoisoned();
                let bucket = state
                    .buckets
                    .entry(key.clone())
                    .or_insert_with(|| StreamBucket::new(None));
                (
                    bucket.warmed,
                    bucket.ring.iter().cloned().collect::<Vec<_>>(),
                    bucket.warmup_in_flight,
                    Arc::clone(&bucket.warmup_wait),
                )
            };
            if already_warmed {
                return Ok(cached);
            }
            if !in_flight {
                let wait_notify = {
                    let mut state = self.state.lock_unpoisoned();
                    if let Some(bucket) = state.buckets.get_mut(key) {
                        if bucket.warmed {
                            return Ok(bucket.ring.iter().cloned().collect());
                        }
                        if !bucket.warmup_in_flight {
                            bucket.warmup_in_flight = true;
                            None
                        } else {
                            Some(Arc::clone(&bucket.warmup_wait))
                        }
                    } else {
                        None
                    }
                };
                if let Some(wait) = wait_notify {
                    wait.notified().await;
                    continue;
                }
                struct WarmupInFlightGuard<'a> {
                    hub: &'a HubInner,
                    key: KlineSubscriptionKey,
                    active: bool,
                }
                impl Drop for WarmupInFlightGuard<'_> {
                    fn drop(&mut self) {
                        if !self.active {
                            return;
                        }
                        let mut state = self.hub.state.lock_unpoisoned();
                        if let Some(bucket) = state.buckets.get_mut(&self.key) {
                            bucket.warmup_in_flight = false;
                            let wait = Arc::clone(&bucket.warmup_wait);
                            drop(state);
                            wait.notify_waiters();
                        }
                    }
                }
                let mut warmup_guard = WarmupInFlightGuard {
                    hub: self,
                    key: key.clone(),
                    active: true,
                };
                let _permit = self
                    .warmup_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("Kline warmup semaphore closed"))?;
                let fetch_limit = limit.clamp(1, 1500);
                let result = client
                    .get_klines(&key.symbol, &key.interval, fetch_limit, None)
                    .await;
                let mut state = self.state.lock_unpoisoned();
                warmup_guard.active = false;
                if let Some(bucket) = state.buckets.get_mut(key) {
                    bucket.warmup_in_flight = false;
                    let wait = Arc::clone(&bucket.warmup_wait);
                    match result {
                        Ok(bars) => {
                            let mut merged: std::collections::BTreeMap<i64, KlineBar> = bucket
                                .ring
                                .iter()
                                .cloned()
                                .map(|b| (b.open_time_ms, b))
                                .collect();
                            for mut bar in bars {
                                if bar.is_closed {
                                    bar.is_closed = true;
                                    merged.insert(bar.open_time_ms, bar);
                                }
                            }
                            bucket.ring.clear();
                            for (_, bar) in merged {
                                if bucket.ring.len() >= MAX_KLINE_RING_CAPACITY {
                                    bucket.ring.pop_front();
                                }
                                bucket.last_closed_open_time_ms = Some(bar.open_time_ms);
                                bucket.ring.push_back(bar);
                            }
                            bucket.warmed = true;
                            let snapshot = bucket.ring.iter().cloned().collect();
                            drop(state);
                            wait.notify_waiters();
                            return Ok(snapshot);
                        }
                        Err(err) => {
                            drop(state);
                            wait.notify_waiters();
                            return Err(err);
                        }
                    }
                }
                return Ok(Vec::new());
            }
            notify.notified().await;
        }
    }

    fn needs_gap_backfill(&self, key: &KlineSubscriptionKey, bar: &KlineBar) -> bool {
        if !bar.is_closed {
            return false;
        }
        let Some(interval_ms) = kline_interval_duration_ms(&key.interval) else {
            return false;
        };
        let (last_closed, client) = self.last_closed_and_client(key);
        matches!(
            (last_closed, client),
            (Some(prev_open), Some(_)) if bar.open_time_ms > prev_open.saturating_add(interval_ms)
        )
    }

    fn ingest_closed_bar_sync(&self, key: &KlineSubscriptionKey, bar: KlineBar) {
        if !bar.is_closed {
            return;
        }
        let mut state = self.state.lock_unpoisoned();
        if let Some(bucket) = state.buckets.get_mut(key) {
            bucket.ingest_closed_bar(bar);
        }
    }

    async fn process_closed_ws_bar(&self, key: &KlineSubscriptionKey, bar: KlineBar) {
        if !bar.is_closed {
            return;
        }
        let Some(interval_ms) = kline_interval_duration_ms(&key.interval) else {
            return;
        };
        let (last_closed, client) = self.last_closed_and_client(key);
        if let (Some(prev_open), Some(rest_client)) = (last_closed, client) {
            if bar.open_time_ms > prev_open.saturating_add(interval_ms) {
                let _gap_guard = self.gap_fill_lock.lock().await;
                let fresh_prev = self.last_closed_and_client(key).0.unwrap_or(prev_open);
                if bar.open_time_ms > fresh_prev.saturating_add(interval_ms) {
                    let missing = ((bar.open_time_ms - fresh_prev) / interval_ms).saturating_sub(1);
                    let fetch_limit = usize::try_from(missing.saturating_add(2))
                        .unwrap_or(1500)
                        .clamp(2, 1500);
                    if let Ok(_permit) = self.warmup_semaphore.acquire().await {
                        match rest_client
                            .get_klines(
                                &key.symbol,
                                &key.interval,
                                fetch_limit,
                                Some(fresh_prev.saturating_add(interval_ms)),
                            )
                            .await
                        {
                            Ok(backfilled) => {
                                let mut state = self.state.lock_unpoisoned();
                                if let Some(bucket) = state.buckets.get_mut(key) {
                                    for item in backfilled {
                                        if item.is_closed && item.open_time_ms < bar.open_time_ms {
                                            bucket.ingest_closed_bar(item);
                                        }
                                    }
                                }
                            }
                            Err(err) => {
                                warn!(
                                    symbol = %key.symbol,
                                    interval = %key.interval,
                                    %err,
                                    "Failed to backfill kline gap after reconnect"
                                );
                            }
                        }
                    }
                }
            }
        }
        let mut state = self.state.lock_unpoisoned();
        if let Some(bucket) = state.buckets.get_mut(key) {
            bucket.ingest_closed_bar(bar);
        }
    }
}

pub(crate) struct KlineSubscriptionGuard {
    inner: Arc<HubInner>,
    slot_id: u64,
}

impl Drop for KlineSubscriptionGuard {
    fn drop(&mut self) {
        let removed_stream = self.inner.state.lock_unpoisoned().detach_slot(self.slot_id);
        if removed_stream {
            self.inner.bump_notify();
        }
    }
}

pub(crate) struct KlineSubscription {
    pub(crate) cached_bars: Vec<KlineBar>,
    pub(crate) rx: broadcast::Receiver<KlineBar>,
    _guard: KlineSubscriptionGuard,
}

/// Shared multiplexed WebSocket `@kline_<interval>` stream hub with deduplicated warmup and
/// automatic REST gap backfill on reconnect.
pub(crate) struct KlineStreamHub {
    inner: Arc<HubInner>,
}

impl Default for KlineStreamHub {
    fn default() -> Self {
        Self::new()
    }
}

impl KlineStreamHub {
    pub(crate) fn new() -> Self {
        Self::with_options(DEFAULT_WS_BASE_URL.to_string(), WS_READ_IDLE_TIMEOUT)
    }

    pub(crate) fn with_options(ws_base_url: String, read_timeout: Duration) -> Self {
        let (notify_tx, _) = watch::channel(0u64);
        Self {
            inner: Arc::new(HubInner {
                state: std::sync::Mutex::new(HubState::default()),
                gap_fill_lock: AsyncMutex::new(()),
                notify_tx,
                warmup_semaphore: Arc::new(Semaphore::new(MAX_WARMUP_CONCURRENCY)),
                ws_base_url,
                read_timeout,
            }),
        }
    }

    pub(crate) async fn subscribe(
        &self,
        symbol: &str,
        interval: &str,
        client: Option<Arc<BinanceFuturesClient>>,
        warmup_bars: usize,
    ) -> anyhow::Result<KlineSubscription> {
        anyhow::ensure!(
            kline_interval_duration_ms(interval).is_some(),
            "Unsupported kline interval: {interval}"
        );
        let key = KlineSubscriptionKey::new(symbol, interval);
        anyhow::ensure!(!key.symbol.is_empty(), "Kline symbol cannot be empty");

        let (slot_id, rx) = {
            let mut state = self.inner.state.lock_unpoisoned();
            state.next_slot_id = state.next_slot_id.wrapping_add(1);
            let slot_id = state.next_slot_id;
            let rx = state.attach_slot(slot_id, key.clone(), client.clone());
            (slot_id, rx)
        };
        let guard = KlineSubscriptionGuard {
            inner: Arc::clone(&self.inner),
            slot_id,
        };
        let warm_res = if let (Some(rest), true) = (client.as_deref(), warmup_bars > 0) {
            Some(self.inner.ensure_warmed(&key, rest, warmup_bars).await)
        } else {
            None
        };
        let start_worker = {
            let mut state = self.inner.state.lock_unpoisoned();
            let start = !state.worker_running;
            if start {
                state.worker_running = true;
            }
            start
        };
        if start_worker {
            let worker_inner = Arc::clone(&self.inner);
            let notify_rx = self.inner.notify_tx.subscribe();
            tokio::spawn(run_kline_worker(worker_inner, notify_rx));
        } else {
            self.inner.bump_notify();
        }
        let cached_bars = match warm_res {
            Some(res) => res?,
            None => {
                let state = self.inner.state.lock_unpoisoned();
                state
                    .buckets
                    .get(&key)
                    .map(|b| b.ring.iter().cloned().collect())
                    .unwrap_or_default()
            }
        };
        Ok(KlineSubscription {
            cached_bars,
            rx,
            _guard: guard,
        })
    }

    #[cfg(test)]
    pub(super) fn active_stream_count(&self) -> usize {
        self.inner.desired_keys().len()
    }
}

#[derive(Serialize)]
struct WsKlineControlCommand {
    method: &'static str,
    params: Vec<String>,
    id: u64,
}

#[derive(Deserialize)]
struct RawWsKlineEnvelope {
    #[serde(default)]
    data: Option<serde_json::Value>,
    #[serde(default, rename = "e")]
    event_type: Option<String>,
    #[serde(default, rename = "s")]
    symbol: Option<String>,
    #[serde(default, rename = "k")]
    kline: Option<RawWsKlineInner>,
}

#[derive(Deserialize)]
struct RawWsKlineInner {
    #[serde(rename = "t")]
    open_time_ms: i64,
    #[serde(rename = "T")]
    close_time_ms: i64,
    #[serde(default, rename = "s")]
    symbol: String,
    #[serde(rename = "i")]
    interval: String,
    #[serde(rename = "o")]
    open: Decimal,
    #[serde(rename = "h")]
    high: Decimal,
    #[serde(rename = "l")]
    low: Decimal,
    #[serde(rename = "c")]
    close: Decimal,
    #[serde(rename = "v")]
    volume: Decimal,
    #[serde(rename = "x")]
    is_closed: bool,
}

pub(super) fn parse_kline_ws_message(text: &str) -> Option<(KlineSubscriptionKey, KlineBar)> {
    let envelope: RawWsKlineEnvelope = serde_json::from_str(text).ok()?;
    let (event_type, top_symbol, kline) = if let Some(data) = envelope.data {
        let nested: RawWsKlineEnvelope = serde_json::from_value(data).ok()?;
        (nested.event_type, nested.symbol, nested.kline)
    } else {
        (envelope.event_type, envelope.symbol, envelope.kline)
    };
    if event_type.as_deref() != Some("kline") {
        return None;
    }
    let k = kline?;
    let symbol = if !k.symbol.trim().is_empty() {
        k.symbol
    } else {
        top_symbol?
    };
    let key = KlineSubscriptionKey::new(&symbol, &k.interval);
    if key.symbol.is_empty() || key.interval.is_empty() {
        return None;
    }
    Some((
        key,
        KlineBar {
            open_time_ms: k.open_time_ms,
            close_time_ms: k.close_time_ms,
            open: k.open,
            high: k.high,
            low: k.low,
            close: k.close,
            volume: k.volume,
            is_closed: k.is_closed,
        },
    ))
}

async fn send_kline_control_batches<W>(
    write: &mut W,
    method: &'static str,
    keys: &[KlineSubscriptionKey],
    cmd_id: &mut u64,
    ws_url: &str,
) -> bool
where
    W: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    for chunk in keys.chunks(MAX_SUBSCRIBE_BATCH) {
        *cmd_id = cmd_id.wrapping_add(1);
        let payload = WsKlineControlCommand {
            method,
            params: chunk
                .iter()
                .map(KlineSubscriptionKey::stream_name)
                .collect(),
            id: *cmd_id,
        };
        let Ok(json) = serde_json::to_string(&payload) else {
            return false;
        };
        match tokio::time::timeout(WS_PONG_WRITE_TIMEOUT, write.send(Message::Text(json))).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                warn!("Kline WS {method} send error on {ws_url}: {error}");
                return false;
            }
            Err(_) => {
                warn!("Kline WS {method} send timed out on {ws_url}");
                return false;
            }
        }
    }
    true
}

async fn run_kline_worker(inner: Arc<HubInner>, mut notify_rx: watch::Receiver<u64>) {
    let mut backoff_secs = 1u64;
    'connect: loop {
        let _ = *notify_rx.borrow_and_update();
        let initial_keys = inner.desired_keys();
        if initial_keys.is_empty() {
            let mut state = inner.state.lock_unpoisoned();
            if state.desired_keys().is_empty() {
                state.worker_running = false;
                return;
            }
            drop(state);
            continue 'connect;
        }
        let base = inner.ws_base_url.trim_end_matches('/');
        let ws_url = format!("{base}/market/ws");
        info!(
            streams = initial_keys.len(),
            "Starting Binance kline WebSocket stream: {ws_url}"
        );

        let connection = tokio::select! {
            result = tokio::time::timeout(
                WS_CONNECT_TIMEOUT,
                connect_async_with_config(&ws_url, Some(upstream_ws_config()), false),
            ) => result,
            should_stop = async {
                loop {
                    if notify_rx.changed().await.is_err() {
                        return true;
                    }
                    if inner.desired_keys().is_empty() {
                        return false;
                    }
                }
            } => {
                if should_stop {
                    inner.state.lock_unpoisoned().worker_running = false;
                    return;
                }
                let mut state = inner.state.lock_unpoisoned();
                if state.desired_keys().is_empty() {
                    state.worker_running = false;
                    return;
                }
                drop(state);
                continue 'connect;
            }
        };

        match connection {
            Ok(Ok((ws_stream, _))) => {
                let _connected =
                    crate::metrics::ActiveGaugeGuard::enter(&crate::metrics::KLINE_WS_CONNECTED);
                backoff_secs = 1;
                let (mut write, mut read) = ws_stream.split();
                let mut cmd_id = 0u64;
                let mut active_keys: BTreeSet<KlineSubscriptionKey> = inner.desired_keys();
                let initial_vec: Vec<_> = active_keys.iter().cloned().collect();
                if send_kline_control_batches(
                    &mut write,
                    "SUBSCRIBE",
                    &initial_vec,
                    &mut cmd_id,
                    &ws_url,
                )
                .await
                {
                    let mut read_deadline = tokio::time::Instant::now() + inner.read_timeout;
                    loop {
                        let next_msg = tokio::select! {
                            msg = read.next() => Some(msg),
                            _ = tokio::time::sleep_until(read_deadline) => None,
                            changed = notify_rx.changed() => {
                                if changed.is_err() {
                                    inner.state.lock_unpoisoned().worker_running = false;
                                    return;
                                }
                                let desired = inner.desired_keys();
                                if desired.is_empty() {
                                    let mut state = inner.state.lock_unpoisoned();
                                    if state.desired_keys().is_empty() {
                                        state.worker_running = false;
                                        return;
                                    }
                                    continue;
                                }
                                let added: Vec<_> = desired.difference(&active_keys).cloned().collect();
                                let removed: Vec<_> = active_keys.difference(&desired).cloned().collect();
                                active_keys = desired;
                                if !send_kline_control_batches(&mut write, "SUBSCRIBE", &added, &mut cmd_id, &ws_url).await
                                    || !send_kline_control_batches(&mut write, "UNSUBSCRIBE", &removed, &mut cmd_id, &ws_url).await
                                {
                                    break;
                                }
                                continue;
                            }
                        };
                        match next_msg {
                            Some(Some(Ok(Message::Ping(payload)))) => {
                                read_deadline = tokio::time::Instant::now() + inner.read_timeout;
                                if !send_ws_pong(&mut write, payload, &ws_url).await {
                                    break;
                                }
                            }
                            Some(Some(Ok(Message::Close(_)))) | Some(None) => break,
                            Some(Some(Ok(msg))) if msg.is_text() => {
                                read_deadline = tokio::time::Instant::now() + inner.read_timeout;
                                if let Ok(text) = msg.to_text() {
                                    if let Some((key, bar)) = parse_kline_ws_message(text) {
                                        debug!(symbol = %key.symbol, interval = %key.interval, open_time = bar.open_time_ms, closed = bar.is_closed, "Received kline frame");
                                        if inner.needs_gap_backfill(&key, &bar) {
                                            let inner_clone = Arc::clone(&inner);
                                            tokio::spawn(async move {
                                                inner_clone.process_closed_ws_bar(&key, bar).await;
                                            });
                                        } else {
                                            inner.ingest_closed_bar_sync(&key, bar);
                                        }
                                    }
                                }
                            }
                            Some(Some(Ok(_))) => {
                                read_deadline = tokio::time::Instant::now() + inner.read_timeout;
                            }
                            Some(Some(Err(err))) => {
                                warn!("Kline WS read error: {err}");
                                break;
                            }
                            None => {
                                warn!(
                                    "Kline WS read timed out after {:?}; reconnecting",
                                    inner.read_timeout
                                );
                                break;
                            }
                        }
                    }
                }
            }
            Ok(Err(err)) => {
                warn!("Failed to connect kline WS {ws_url}: {err}");
            }
            Err(_) => {
                warn!("Timed out connecting kline WS {ws_url}");
            }
        }
        if inner.desired_keys().is_empty() {
            continue 'connect;
        }
        crate::metrics::KLINE_WS_RECONNECTS.inc();
        let jitter_ms = rand::random::<u64>() % (backoff_secs * 500 + 1) + backoff_secs * 500;
        tokio::select! {
            _ = sleep(Duration::from_millis(jitter_ms)) => {}
            changed = notify_rx.changed() => {
                if changed.is_err() {
                    inner.state.lock_unpoisoned().worker_running = false;
                    return;
                }
                if inner.desired_keys().is_empty() {
                    let mut state = inner.state.lock_unpoisoned();
                    if state.desired_keys().is_empty() {
                        state.worker_running = false;
                        return;
                    }
                }
                continue 'connect;
            }
        }
        backoff_secs = (backoff_secs * 2).min(30);
    }
}
