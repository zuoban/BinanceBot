pub mod backtest;
pub(crate) mod core;
mod grid;
pub(crate) mod indicators;
mod martingale;
pub(crate) mod precision;
mod trend;

pub use grid::GridTradingEngine;
pub use martingale::MartingaleTradingEngine;
pub(crate) use precision::SymbolRules;
pub use trend::TrendTradingEngine;

#[cfg(test)]
mod paper_db_tests;
