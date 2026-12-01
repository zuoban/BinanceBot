use crate::exchange::BinanceOrderResponse;
use crate::types::{GridOrder, ObservedOrderIdentity};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

pub(crate) type InitialResponseObservation = (String, String, String, BinanceOrderResponse);
pub(crate) type IdentityObservationPair = (GridOrder, ObservedOrderIdentity);

#[derive(Clone)]
pub(crate) struct InitialOrderResponseBatch {
    pub(crate) batch_id: String,
    pub(crate) responses: Vec<InitialResponseObservation>,
    pub(crate) identities: Vec<IdentityObservationPair>,
}

pub(crate) type DisagreementPair = (BinanceOrderResponse, BinanceOrderResponse);
pub(crate) type SymbolDisagreements = BTreeMap<String, VecDeque<DisagreementPair>>;

#[derive(Default)]
pub(crate) struct OrderEvidenceBook {
    pub(crate) provisional_order_ids: HashMap<[u8; 32], BTreeSet<String>>,
    pub(crate) order_identity_conflicts: HashMap<[u8; 32], BTreeMap<String, GridOrder>>,
    pub(crate) order_identity_observations:
        HashMap<[u8; 32], BTreeMap<String, Vec<ObservedOrderIdentity>>>,
    pub(crate) provisional_order_observations:
        HashMap<[u8; 32], BTreeMap<String, Vec<ObservedOrderIdentity>>>,
    pub(crate) loaded_identity_scopes: HashMap<[u8; 32], HashSet<String>>,
    pub(crate) terminal_order_disagreements:
        HashMap<[u8; 32], BTreeMap<String, SymbolDisagreements>>,
    pub(crate) initial_order_responses:
        HashMap<[u8; 32], HashMap<String, VecDeque<InitialOrderResponseBatch>>>,
}

impl OrderEvidenceBook {
    pub(crate) fn has_conflict(&self, account: [u8; 32], id: &str) -> bool {
        self.order_identity_conflicts
            .get(&account)
            .is_some_and(|orders| orders.contains_key(id))
    }

    pub(crate) fn get_conflict(&self, account: [u8; 32], id: &str) -> Option<&GridOrder> {
        self.order_identity_conflicts
            .get(&account)
            .and_then(|orders| orders.get(id))
    }

    pub(crate) fn insert_conflict(&mut self, account: [u8; 32], order: GridOrder) {
        self.order_identity_conflicts
            .entry(account)
            .or_default()
            .insert(order.client_order_id.clone(), order);
    }

    pub(crate) fn remove_conflict(&mut self, account: [u8; 32], id: &str) {
        if let Some(orders) = self.order_identity_conflicts.get_mut(&account) {
            orders.remove(id);
            if orders.is_empty() {
                self.order_identity_conflicts.remove(&account);
            }
        }
    }

    pub(crate) fn has_conflicts_for_scope(&self, account: [u8; 32], symbol: &str) -> bool {
        self.order_identity_conflicts
            .get(&account)
            .is_some_and(|orders| orders.values().any(|order| order.symbol == symbol))
    }

    pub(crate) fn conflicts_for_scope(&self, account: [u8; 32], symbol: &str) -> Vec<GridOrder> {
        self.order_identity_conflicts
            .get(&account)
            .map(|orders| {
                orders
                    .values()
                    .filter(|order| order.symbol == symbol)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn is_provisional(&self, account: [u8; 32], id: &str) -> bool {
        self.provisional_order_ids
            .get(&account)
            .is_some_and(|ids| ids.contains(id))
    }

    pub(crate) fn mark_provisional(&mut self, account: [u8; 32], id: &str) {
        if !self.is_provisional(account, id) {
            self.provisional_order_ids
                .entry(account)
                .or_default()
                .insert(id.to_owned());
        }
    }

    pub(crate) fn remove_provisional_id(&mut self, account: [u8; 32], id: &str) {
        if let Some(ids) = self.provisional_order_ids.get_mut(&account) {
            ids.remove(id);
            if ids.is_empty() {
                self.provisional_order_ids.remove(&account);
            }
        }
    }

    pub(crate) fn clear_provisional(&mut self, account: [u8; 32], id: &str) {
        self.remove_provisional_id(account, id);
        if let Some(obs) = self.provisional_order_observations.get_mut(&account) {
            obs.remove(id);
            if obs.is_empty() {
                self.provisional_order_observations.remove(&account);
            }
        }
    }

    pub(crate) fn provisional_order_ids_for(&self, account: [u8; 32]) -> Vec<String> {
        self.provisional_order_ids
            .get(&account)
            .map(|ids| ids.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub(crate) fn is_scope_loaded(&self, account: [u8; 32], scope: &str) -> bool {
        self.loaded_identity_scopes
            .get(&account)
            .is_some_and(|scopes| scopes.contains(scope))
    }

    pub(crate) fn mark_scope_loaded(&mut self, account: [u8; 32], scope: &str) {
        if !self.is_scope_loaded(account, scope) {
            self.loaded_identity_scopes
                .entry(account)
                .or_default()
                .insert(scope.to_owned());
        }
    }

    pub(crate) fn has_observations(&self, account: [u8; 32], id: &str) -> bool {
        self.order_identity_observations
            .get(&account)
            .is_some_and(|obs| obs.contains_key(id))
    }

    pub(crate) fn get_observations(
        &self,
        account: [u8; 32],
        id: &str,
    ) -> Option<&[ObservedOrderIdentity]> {
        self.order_identity_observations
            .get(&account)
            .and_then(|obs| obs.get(id))
            .map(Vec::as_slice)
    }

    pub(crate) fn insert_observation(
        &mut self,
        account: [u8; 32],
        id: &str,
        observed: ObservedOrderIdentity,
    ) {
        let account_obs = self.order_identity_observations.entry(account).or_default();
        if let Some(items) = account_obs.get_mut(id) {
            if !items.contains(&observed) {
                items.push(observed);
            }
        } else {
            account_obs.insert(id.to_owned(), vec![observed]);
        }
    }

    pub(crate) fn remove_observations(&mut self, account: [u8; 32], id: &str) {
        if let Some(obs) = self.order_identity_observations.get_mut(&account) {
            obs.remove(id);
            if obs.is_empty() {
                self.order_identity_observations.remove(&account);
            }
        }
    }

    pub(crate) fn has_pending_initial_responses(&self, account: [u8; 32], symbol: &str) -> bool {
        self.initial_order_responses
            .get(&account)
            .and_then(|symbols| symbols.get(symbol))
            .is_some_and(|batches| !batches.is_empty())
    }

    pub(crate) fn first_initial_response_batch(
        &self,
        account: [u8; 32],
        symbol: &str,
    ) -> Option<InitialOrderResponseBatch> {
        self.initial_order_responses
            .get(&account)
            .and_then(|symbols| symbols.get(symbol))
            .and_then(|batches| batches.front())
            .cloned()
    }

    pub(crate) fn pop_initial_response_batch(&mut self, account: [u8; 32], symbol: &str) {
        if let Some(symbols) = self.initial_order_responses.get_mut(&account) {
            if let Some(batches) = symbols.get_mut(symbol) {
                batches.pop_front();
                if batches.is_empty() {
                    symbols.remove(symbol);
                }
            }
            if symbols.is_empty() {
                self.initial_order_responses.remove(&account);
            }
        }
    }

    pub(crate) fn has_terminal_disagreements(&self, account: [u8; 32], symbol: &str) -> bool {
        self.terminal_order_disagreements
            .get(&account)
            .and_then(|symbols| symbols.get(symbol))
            .is_some_and(|orders| !orders.is_empty())
    }

    pub(crate) fn first_terminal_disagreement(
        &self,
        account: [u8; 32],
        symbol: &str,
    ) -> Option<(String, DisagreementPair)> {
        self.terminal_order_disagreements
            .get(&account)
            .and_then(|symbols| symbols.get(symbol))
            .and_then(|orders| {
                orders
                    .iter()
                    .find_map(|(id, list)| list.front().map(|pair| (id.clone(), pair.clone())))
            })
    }

    pub(crate) fn pop_terminal_disagreement(
        &mut self,
        account: [u8; 32],
        symbol: &str,
        client_id: &str,
    ) {
        if let Some(symbols) = self.terminal_order_disagreements.get_mut(&account) {
            if let Some(orders) = symbols.get_mut(symbol) {
                if let Some(list) = orders.get_mut(client_id) {
                    list.pop_front();
                    if list.is_empty() {
                        orders.remove(client_id);
                    }
                }
                if orders.is_empty() {
                    symbols.remove(symbol);
                }
            }
            if symbols.is_empty() {
                self.terminal_order_disagreements.remove(&account);
            }
        }
    }
}

pub(crate) fn unresolved_filled_quantity(order: &BinanceOrderResponse) -> bool {
    order.status == "FILLED" && order.executed_qty <= Decimal::ZERO
}

fn non_terminal_responses_disagree(a: &BinanceOrderResponse, b: &BinanceOrderResponse) -> bool {
    if !matches!(a.status.as_str(), "NEW" | "PARTIALLY_FILLED")
        || !matches!(b.status.as_str(), "NEW" | "PARTIALLY_FILLED")
    {
        return false;
    }
    b.executed_qty < a.executed_qty
        || (a.status == "PARTIALLY_FILLED" && b.status == "NEW")
        || a.update_time
            .zip(b.update_time)
            .is_some_and(|(first, second)| second < first)
        || a.orig_qty != b.orig_qty
        || (a.executed_qty > Decimal::ZERO
            && a.executed_qty == b.executed_qty
            && a.avg_price.is_some_and(|first| {
                first > Decimal::ZERO && b.avg_price.is_none_or(|second| second != first)
            }))
}

fn open_to_terminal_disagrees(a: &BinanceOrderResponse, b: &BinanceOrderResponse) -> bool {
    let valid_start = match a.status.as_str() {
        "NEW" => a.executed_qty == Decimal::ZERO,
        "PARTIALLY_FILLED" => a.executed_qty > Decimal::ZERO && a.executed_qty < a.orig_qty,
        _ => false,
    };
    let valid_end = b.executed_qty >= a.executed_qty
        && b.executed_qty <= b.orig_qty
        && (b.status != "FILLED" || b.executed_qty == b.orig_qty);
    let stable_average = a.executed_qty != b.executed_qty
        || a.executed_qty == Decimal::ZERO
        || a.avg_price.is_none_or(|first| {
            first <= Decimal::ZERO || b.avg_price.is_some_and(|second| second == first)
        });
    let ordered_time = a
        .update_time
        .zip(b.update_time)
        .is_none_or(|(first, second)| second >= first);
    !(valid_start && valid_end && stable_average && a.orig_qty == b.orig_qty && ordered_time)
}

fn terminal_snapshots_disagree(a: &BinanceOrderResponse, b: &BinanceOrderResponse) -> bool {
    let old_avg = a.avg_price.filter(|price| *price > Decimal::ZERO);
    let new_avg = b.avg_price.filter(|price| *price > Decimal::ZERO);
    let price_completed = a.price <= Decimal::ZERO && b.price > Decimal::ZERO;
    let avg_completed = old_avg.is_none() && new_avg.is_some();
    let price_compatible = a.price == b.price
        || (a.price <= Decimal::ZERO && b.price <= Decimal::ZERO)
        || price_completed;
    let avg_compatible = old_avg == new_avg || avg_completed;
    let completed_evidence = a.status == b.status
        && a.executed_qty > Decimal::ZERO
        && a.executed_qty == b.executed_qty
        && price_compatible
        && avg_compatible
        && (price_completed || avg_completed);
    a.status != b.status
        || a.executed_qty != b.executed_qty
        || a.orig_qty != b.orig_qty
        || !price_compatible
        || !avg_compatible
        || (a.update_time != b.update_time
            && !(completed_evidence
                && match (a.update_time, b.update_time) {
                    (Some(first), Some(second)) => second >= first,
                    (Some(_), None) => false,
                    _ => true,
                }))
}

pub(crate) fn terminal_responses_disagree(
    a: &BinanceOrderResponse,
    b: &BinanceOrderResponse,
) -> bool {
    if !a.matches_identity(b) {
        return false;
    }
    if (unresolved_filled_quantity(a) && a.executed_qty <= Decimal::ZERO)
        || unresolved_filled_quantity(b)
    {
        return false;
    }
    if !a.is_terminal() && !b.is_terminal() {
        return non_terminal_responses_disagree(a, b);
    }
    if matches!(a.status.as_str(), "NEW" | "PARTIALLY_FILLED") && b.is_terminal() {
        return open_to_terminal_disagrees(a, b);
    }
    terminal_snapshots_disagree(a, b)
}
