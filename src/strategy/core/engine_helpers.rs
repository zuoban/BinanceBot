use crate::exchange::ws::KlineSubscription;
use crate::exchange::BinanceOrderResponse;
use crate::types::KlineBar;
use rust_decimal::Decimal;
use tokio::sync::{broadcast, watch};

pub(crate) async fn recv_kline_bar(sub: &mut Option<KlineSubscription>) -> Option<KlineBar> {
    let Some(subscription) = sub.as_mut() else {
        return std::future::pending().await;
    };
    loop {
        match subscription.rx.recv().await {
            Ok(bar) => return Some(bar),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

pub(crate) async fn recv_user_data_wakeup(rx: &mut Option<watch::Receiver<u64>>) -> bool {
    let Some(receiver) = rx.as_mut() else {
        return std::future::pending().await;
    };
    receiver.changed().await.is_ok()
}

pub(crate) fn execution_price(order: &BinanceOrderResponse, fallback: Decimal) -> Decimal {
    order
        .avg_price
        .filter(|p| *p > Decimal::ZERO)
        .unwrap_or_else(|| {
            if order.price > Decimal::ZERO {
                order.price
            } else {
                fallback
            }
        })
}
