pub(crate) mod evidence_book;
pub(crate) mod execution;
pub(crate) mod paper_broker;
pub(crate) mod risk;

pub(crate) use execution::{
    ExecutionContext, HedgeModeCheckResult, LegSyncFailure, StopMarketOutcome,
};
pub(crate) use paper_broker::{PaperBroker, PaperStopOrder};
pub(crate) use risk::RiskGuardEvaluator;

#[cfg(test)]
mod tests;
