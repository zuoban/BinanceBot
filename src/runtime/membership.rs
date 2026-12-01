use super::{PreparePairOptions, TradingRuntime};
use crate::config::{AppConfig, GlobalConfig};
use crate::lifecycle::remove_engine;
use crate::server::AppState;
use crate::strategy::SymbolRules;
use crate::sync_ext::MutexUnpoisonedExt;
use std::sync::Arc;
use std::time::Duration;

struct ActiveRemoval(Arc<std::sync::Mutex<Option<String>>>);

impl Drop for ActiveRemoval {
    fn drop(&mut self) {
        *self.0.lock_unpoisoned() = None;
    }
}

impl TradingRuntime {
    pub(super) async fn add_strategy(
        &mut self,
        mut config: AppConfig,
        force_fresh_id: bool,
    ) -> anyhow::Result<String> {
        let _membership = self.handle.membership_lock.lock().await;
        let saved = self.handle.db.load_saved_config().await?;
        GlobalConfig::from_app(&saved).apply_to(&mut config);
        config.validate()?;
        let rules = self.validate_new_pair_rules(&config).await?;
        let added_mode = config.exchange.trading_mode();
        let db_saved = config.clone();
        let (strategy_id, previous_unclean) = self
            .handle
            .db
            .run_blocking(move |db| db.add_strategy_config(&db_saved, force_fresh_id))
            .await?;
        config.strategy_id = Some(strategy_id.clone());
        self.global_position_limit
            .membership_ready
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let pair = match self
            .prepare_pair_with_state(
                config,
                PreparePairOptions {
                    multi: true,
                    prearmed: Some(previous_unclean),
                    ..Default::default()
                },
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                self.rollback_failed_add_strategy(strategy_id, added_mode, previous_unclean)
                    .await;
                return Err(err);
            }
        };
        *pair.state.rules.write().await = rules;
        self.handle.register_engine(&pair);
        self.pairs.push(pair);
        *self.handle.states.write().await = self.states();
        self.global_position_limit
            .membership_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.global_position_limit.check().await;
        Ok(strategy_id)
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) async fn add_pair(&mut self, config: AppConfig) -> anyhow::Result<()> {
        let _: String = self.add_strategy(config, false).await?;
        Ok(())
    }

    async fn validate_new_pair_rules(&self, config: &AppConfig) -> anyhow::Result<SymbolRules> {
        let symbol = &config.exchange.symbol;
        let requested_leg = config.leg_scope();
        for pair in &self.pairs {
            let existing = pair.state.config.read().await;
            if existing.exchange.symbol.eq_ignore_ascii_case(symbol)
                && existing.leg_scope().conflicts_with(requested_leg)
            {
                let label = existing
                    .strategy_name
                    .clone()
                    .unwrap_or_else(|| pair.state.strategy_id().to_string());
                anyhow::bail!(
                    "{} 的 {} 仓位腿已被策略「{}」占用，请选用其他方向或创建其他交易对",
                    symbol,
                    requested_leg.label_zh(),
                    label
                );
            }
        }
        let info = self
            .exchange_client(&config.exchange)
            .get_exchange_info(Some(symbol))
            .await
            .map_err(|error| {
                if matches!(
                    error.downcast_ref::<crate::exchange::ExchangeError>(),
                    Some(crate::exchange::ExchangeError::ApiError { code: -1121, .. })
                ) {
                    anyhow::anyhow!("币安交易对 {} 不存在", symbol)
                } else {
                    anyhow::Error::msg(crate::server::routes::sanitized_probe_error(
                        &format!("暂时无法验证交易对 {symbol}"),
                        &error,
                    ))
                }
            })?;
        if config.strategy_type() == crate::config::StrategyType::Grid {
            SymbolRules::parse_and_validate_interval(&info, symbol, config.grid.grid_interval)
        } else {
            SymbolRules::from_trading_exchange_info(&info, symbol)
                .map_err(|err| err.into_chinese_error(symbol))
        }
    }

    async fn rollback_failed_add_strategy(
        &self,
        strategy_id: String,
        mode: crate::types::TradingMode,
        previous_unclean: bool,
    ) {
        let rollback = self
            .handle
            .db
            .run_blocking(move |db| {
                let _ = db.remove_strategy_config(&strategy_id)?;
                if !previous_unclean {
                    db.clear_strategy_execution_guard(&strategy_id, mode)?;
                }
                Ok(())
            })
            .await;
        match rollback {
            Ok(()) => {
                self.global_position_limit
                    .membership_ready
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Err(rollback_err) => {
                tracing::error!(
                    %rollback_err,
                    "Failed to roll back persisted strategy config after add_strategy failure"
                );
                self.global_position_limit.check().await;
            }
        }
    }

    pub(super) async fn remove_strategy(&mut self, id_or_symbol: &str) -> anyhow::Result<()> {
        let membership_lock = self.handle.membership_lock.clone();
        let _membership = membership_lock.lock().await;
        let (index, strategy_id, symbol, _removal) = self.admit_pair_removal(id_or_symbol).await?;
        let pair = &mut self.pairs[index];
        pair.signal_shutdown();
        let mut result =
            remove_engine(&pair.state, &mut pair.engine, Duration::from_secs(30)).await;
        let state = pair.state.clone();
        pair.stop_background().await;
        // Retired states reject new verification admission. Finish old commits
        // before either removing the member or restoring a replacement.
        // Use the old state's lock, and release it before replacement startup.
        state.drain_trade_commits().await;
        if result.is_ok() {
            result = self
                .verify_pair_flat_before_removal(&state, &strategy_id, &symbol)
                .await;
        }
        if result.is_ok() {
            let db_strategy_id = strategy_id.clone();
            result = self
                .handle
                .db
                .run_blocking(move |db| db.remove_strategy_config(&db_strategy_id).map(|_| ()))
                .await;
        }
        if let Err(error) = result {
            return self.recover_pair_after_failed_removal(index, error).await;
        }
        self.pairs.remove(index);
        *self.handle.states.write().await = self.states();
        Ok(())
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) async fn remove_pair(&mut self, symbol: &str) -> anyhow::Result<()> {
        self.remove_strategy(symbol).await
    }

    async fn admit_pair_removal(
        &mut self,
        id_or_symbol: &str,
    ) -> anyhow::Result<(usize, String, String, ActiveRemoval)> {
        anyhow::ensure!(self.pairs.len() > 1, "至少保留一个交易对");
        let index = if let Some(idx) = self
            .pairs
            .iter()
            .position(|pair| pair.state.strategy_id() == id_or_symbol)
        {
            idx
        } else {
            let matches: Vec<usize> = self
                .pairs
                .iter()
                .enumerate()
                .filter_map(|(i, pair)| {
                    (pair.state.pair_scope() == Some(id_or_symbol)).then_some(i)
                })
                .collect();
            match matches.as_slice() {
                [] => return Err(anyhow::anyhow!("交易对不存在")),
                [idx] => *idx,
                _ => anyhow::bail!("该交易对存在多个策略，请通过 strategy_id 删除"),
            }
        };
        anyhow::ensure!(
            !self.pairs[index].recovery_failed,
            "策略重建失败，请重启程序并核实交易所状态"
        );
        anyhow::ensure!(
            !self.pairs[index].engine_joined,
            "策略引擎已退出，请重启程序并核实交易所状态"
        );
        let strategy_id = self.pairs[index].state.strategy_id().to_string();
        let symbol = match self.pairs[index].state.pair_scope() {
            Some(scope) => scope.to_string(),
            None => self.pairs[index]
                .state
                .config
                .read()
                .await
                .exchange
                .symbol
                .clone(),
        };
        let pair = &mut self.pairs[index];
        let control_lock = pair.state.socket_control_lock.clone();
        let control = control_lock.write().await;
        anyhow::ensure!(
            *pair.state.status.read().await == crate::types::BotStatus::Paused,
            "请先暂停该策略并等待挂单撤销完成"
        );
        anyhow::ensure!(
            pair.state.active_orders.read().await.is_empty(),
            "仍有挂单，请先撤单并等待交易所确认"
        );
        // Claim the engine only once all potentially blocking admission checks
        // are complete. Shutdown can stop it while removal waits for those locks.
        let removal = {
            let mut active = self.handle.active_removal.lock_unpoisoned();
            anyhow::ensure!(
                !*self.handle.stop.borrow(),
                "程序正在退出，无法修改交易对列表"
            );
            *active = Some(strategy_id.clone());
            ActiveRemoval(self.handle.active_removal.clone())
        };
        pair.state.retire();
        drop(control);
        Ok((index, strategy_id, symbol, removal))
    }

    async fn verify_pair_flat_before_removal(
        &self,
        state: &Arc<AppState>,
        strategy_id: &str,
        symbol: &str,
    ) -> anyhow::Result<()> {
        let config = state.config.read().await.clone();
        if config.exchange.is_paper() {
            self.verify_paper_pair_flat(state, strategy_id, symbol)
                .await
        } else {
            self.verify_live_pair_flat(state, &config.exchange, symbol, config.leg_scope())
                .await
        }
    }

    async fn verify_paper_pair_flat(
        &self,
        state: &Arc<AppState>,
        strategy_id: &str,
        symbol: &str,
    ) -> anyhow::Result<()> {
        let paper_strategy_id = strategy_id.to_string();
        let paper_symbol = symbol.to_string();
        let saved = state
            .db
            .run_blocking(move |db| {
                db.load_paper_state_for_strategy(&paper_strategy_id, &paper_symbol)
            })
            .await;
        match saved {
            Err(error) => Err(error.context("无法确认模拟盘持仓，无法移除交易对")),
            Ok(Some((saved_pos, saved_acc))) if !saved_pos.size.is_zero() => {
                *state.position.write().await = saved_pos;
                *state.account.write().await = saved_acc;
                self.global_position_limit.check().await;
                Err(anyhow::anyhow!("仍有持仓，请先平仓再移除交易对"))
            }
            Ok(_) if state.position.read().await.size.is_zero() => Ok(()),
            Ok(_) => Err(anyhow::anyhow!("仍有持仓，请先平仓再移除交易对")),
        }
    }

    async fn verify_live_pair_flat(
        &self,
        state: &Arc<AppState>,
        exchange: &crate::config::ExchangeConfig,
        symbol: &str,
        leg_scope: crate::config::PositionLegScope,
    ) -> anyhow::Result<()> {
        let client = self.exchange_client(exchange);
        let sync_res = client.sync_server_time().await;
        if let Err(error) = sync_res {
            state
                .global_position_ready
                .store(false, std::sync::atomic::Ordering::SeqCst);
            self.global_position_limit.check().await;
            return Err(error
                .context("同步交易所时间失败")
                .context("查询交易所持仓失败，无法移除交易对"));
        }
        match leg_scope {
            crate::config::PositionLegScope::Long | crate::config::PositionLegScope::Short => {
                match client.get_position(symbol, leg_scope.as_str()).await {
                    Ok(Some(position)) => {
                        let has_position = !position.position_amt.is_zero();
                        *state.position.write().await =
                            position.into_position_info(Some(chrono::Utc::now()));
                        if has_position {
                            self.global_position_limit.check().await;
                            Err(anyhow::anyhow!("仍有持仓，请先平仓再移除交易对"))
                        } else {
                            Ok(())
                        }
                    }
                    Ok(None) => {
                        state
                            .global_position_ready
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        self.global_position_limit.check().await;
                        Err(anyhow::anyhow!("无法确认交易所持仓，请稍后重试"))
                    }
                    Err(error) => {
                        state
                            .global_position_ready
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        self.global_position_limit.check().await;
                        Err(error.context("查询交易所持仓失败，无法移除交易对"))
                    }
                }
            }
            crate::config::PositionLegScope::Both => {
                match client.get_symbol_hedge_positions(symbol).await {
                    Ok(legs) => {
                        let has_position = legs
                            .long
                            .as_ref()
                            .is_some_and(|p| !p.position_amt.is_zero())
                            || legs
                                .short
                                .as_ref()
                                .is_some_and(|p| !p.position_amt.is_zero());
                        if legs.long.is_none() && legs.short.is_none() {
                            state
                                .global_position_ready
                                .store(false, std::sync::atomic::Ordering::SeqCst);
                            self.global_position_limit.check().await;
                            return Err(anyhow::anyhow!("无法确认交易所持仓，请稍后重试"));
                        }
                        if has_position {
                            self.global_position_limit.check().await;
                            Err(anyhow::anyhow!("仍有持仓，请先平仓再移除交易对"))
                        } else {
                            Ok(())
                        }
                    }
                    Err(error) => {
                        state
                            .global_position_ready
                            .store(false, std::sync::atomic::Ordering::SeqCst);
                        self.global_position_limit.check().await;
                        Err(error.context("查询交易所持仓失败，无法移除交易对"))
                    }
                }
            }
        }
    }

    async fn recover_pair_after_failed_removal(
        &mut self,
        index: usize,
        error: anyhow::Error,
    ) -> anyhow::Result<()> {
        // The engine may have committed a configuration update while stopping.
        let config = self.pairs[index].state.config.read().await.clone();
        // Keep the last known exposure visible while a replacement reconciles.
        let previous_state = Some((
            self.pairs[index].state.position.read().await.clone(),
            self.pairs[index].state.account.read().await.clone(),
        ));
        match self
            .prepare_pair_with_state(
                config,
                PreparePairOptions {
                    multi: true,
                    previous_state,
                    force_paused: true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(replacement) => {
                self.handle.register_engine(&replacement);
                self.pairs[index] = replacement;
                *self.handle.states.write().await = self.states();
                self.global_position_limit.check().await;
                Err(error)
            }
            Err(restart_error) => {
                tracing::error!(
                    error = %format_args!("{restart_error:#}"),
                    "Failed to restart strategy after failed pair removal"
                );
                self.pairs[index].recovery_failed = true;
                // Keep the retired member in the risk set. Its position can
                // still exist, but its stopped engine can no longer refresh it.
                self.pairs[index]
                    .state
                    .global_position_initialized
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                self.pairs[index]
                    .state
                    .global_position_ready
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                self.global_position_limit.check().await;
                Err(error.context("删除失败后无法重启策略，请查看服务器日志"))
            }
        }
    }
}
