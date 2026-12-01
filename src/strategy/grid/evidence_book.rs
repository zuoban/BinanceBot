pub(super) use super::*;
pub(super) use crate::strategy::core::evidence_book::{
    terminal_responses_disagree, InitialOrderResponseBatch, OrderEvidenceBook,
};

impl GridTradingEngine {
    pub(super) fn insert_identity_observation(
        &mut self,
        account: [u8; 32],
        id: &str,
        observed: ObservedOrderIdentity,
    ) {
        self.evidence.insert_observation(account, id, observed);
    }

    pub(super) fn record_identity_conflict_observation(
        &mut self,
        account: [u8; 32],
        expected: &GridOrder,
        observed: ObservedOrderIdentity,
    ) {
        self.evidence
            .mark_provisional(account, &expected.client_order_id);
        self.evidence.insert_conflict(account, expected.clone());
        self.evidence
            .insert_observation(account, &expected.client_order_id, observed);
    }

    pub(super) fn record_differing_identity(
        &mut self,
        account: [u8; 32],
        id: &str,
        candidate: &GridOrder,
        expected: &GridOrder,
    ) {
        if let Some(observed) = ObservedOrderIdentity::from_order(candidate) {
            if !observed.matches_order(expected) {
                self.evidence.insert_observation(account, id, observed);
            }
        }
    }

    pub(super) fn promote_provisional_observations(
        &mut self,
        account: [u8; 32],
        id: &str,
        expected: &GridOrder,
    ) {
        let mut empty_account = false;
        let removed = self
            .evidence
            .provisional_order_observations
            .get_mut(&account)
            .and_then(|obs| {
                let items = obs.remove(id);
                empty_account = obs.is_empty();
                items
            });
        if empty_account {
            self.evidence
                .provisional_order_observations
                .remove(&account);
        }
        if let Some(observed) = removed {
            for item in observed {
                if !item.matches_order(expected) {
                    self.evidence.insert_observation(account, id, item);
                }
            }
        }
    }

    pub(super) fn track_identity_conflict(
        &mut self,
        expected: &GridOrder,
        observed: &BinanceOrderResponse,
    ) {
        self.record_identity_conflict_observation(
            self.client.account_identity_key(),
            expected,
            ObservedOrderIdentity::from_response(observed),
        );
    }

    pub(super) fn track_provisional_observation(&mut self, observed: &BinanceOrderResponse) {
        let account = self.client.account_identity_key();
        self.evidence
            .mark_provisional(account, &observed.client_order_id);
        let account_obs = self
            .evidence
            .provisional_order_observations
            .entry(account)
            .or_default();
        let identity = ObservedOrderIdentity::from_response(observed);
        if let Some(observations) = account_obs.get_mut(&observed.client_order_id) {
            if !observations.contains(&identity) {
                observations.push(identity);
            }
        } else {
            account_obs.insert(observed.client_order_id.clone(), vec![identity]);
        }
    }

    pub(super) fn collect_identity_observations(
        &self,
        account: [u8; 32],
        symbol: &str,
    ) -> Option<Vec<(GridOrder, ObservedOrderIdentity)>> {
        let Some(account_obs) = self.evidence.order_identity_observations.get(&account) else {
            return Some(Vec::new());
        };
        let mut records = Vec::new();
        for (id, observations) in account_obs {
            let expected = self.evidence.get_conflict(account, id)?;
            if expected.symbol == symbol {
                records.extend(
                    observations
                        .iter()
                        .map(|observed| (expected.clone(), observed.clone())),
                );
            }
        }
        Some(records)
    }
}
