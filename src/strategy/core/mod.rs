pub(crate) mod evidence_book;
pub(crate) mod execution;
pub(crate) mod paper_broker;
pub(crate) mod pnl_reconcile;
pub(crate) mod risk;

pub(crate) use execution::{
    ExecutionContext, HedgeModeCheckResult, LegSyncFailure, StopMarketOutcome,
};
pub(crate) use paper_broker::{PaperBroker, PaperStopOrder};
pub(crate) use pnl_reconcile::PnlReconciler;
pub(crate) use risk::RiskGuardEvaluator;

#[cfg(test)]
mod tests;
