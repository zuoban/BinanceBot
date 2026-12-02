type Decimal = string;
export type Mode = 'PAPER' | 'LIVE' | 'UNKNOWN';
export type Status = 'RUNNING' | 'PAUSED' | 'STOPPED' | 'ERROR';
export type Action = 'pause' | 'resume' | 'cancel_all' | 'rebalance' | 'reverse' | 'close_round';
export type StrategyType = 'grid' | 'martingale' | 'trend';
export type TrendDirectionMode = 'LONG' | 'SHORT' | 'BOTH';
export type SupertrendStopMode = 'supertrend_band' | 'fixed_atr_mult' | 'tighter_of_both';
export type TrendTemplateConfig =
  | { template: 'donchian'; entry_period: number; exit_period: number; filter_ema_period: number | null }
  | { template: 'dual_ema'; fast_period: number; slow_period: number; min_spread_pct: Decimal; cooldown_bars: number }
  | { template: 'supertrend'; atr_period: number; multiplier: Decimal; stop_mode: SupertrendStopMode };
export type TrendSizingMode =
  | { mode: 'fixed_notional'; order_usdc: Decimal }
  | { mode: 'fixed_risk_atr'; risk_usdc: Decimal; atr_period: number; stop_atr_mult: Decimal; max_position_usdc: Decimal };
export interface AdxFilterConfig {
  period: number;
  min_adx: Decimal;
}
export interface TrendConfig {
  direction: TrendDirectionMode;
  kline_interval: string;
  template: TrendTemplateConfig;
  sizing: TrendSizingMode;
  atr_period: number;
  stop_atr_mult: Decimal | null;
  trailing_activation_pct: Decimal | null;
  trailing_callback_pct: Decimal | null;
  trailing_atr_mult: Decimal | null;
  sl_update_debounce_pct: Decimal;
  max_position_usdc: Decimal | null;
  min_liquidation_distance_pct: Decimal | null;
  adx_filter?: AdxFilterConfig | null;
}
export type TrendPositionState = 'flat' | 'long' | 'short';
export interface TrendRuntimeSummary {
  position_state: TrendPositionState;
  entry_price?: Decimal | null;
  entry_atr?: Decimal | null;
  stop_loss_price?: Decimal | null;
  trailing_stop_price?: Decimal | null;
  trailing_extreme_price?: Decimal | null;
  stop_order_algo_id?: number | null;
  last_signal?: string | null;
  last_processed_kline_close_ms?: number | null;
  cooldown_remaining: number;
  latest_atr?: Decimal | null;
  latest_adx?: Decimal | null;
  latest_fast_ema?: Decimal | null;
  latest_slow_ema?: Decimal | null;
  latest_donchian_high?: Decimal | null;
  latest_donchian_low?: Decimal | null;
  latest_supertrend?: Decimal | null;
  latest_supertrend_dir?: string | null;
  awaiting_post_resume_bar: boolean;
}
export type MartingaleBaseOrderType = 'MARKET' | 'LIMIT';
export interface RsiFilterConfig {
  interval: string;
  period: number;
  threshold: Decimal;
}
export interface TrendEmaFilterConfig {
  interval: string;
  period: number;
}
export interface MartingaleConfig {
  direction: 'LONG' | 'SHORT';
  base_order_usdc: Decimal;
  safety_order_usdc: Decimal;
  max_safety_orders: number;
  price_deviation_pct: Decimal;
  step_scale: Decimal;
  volume_scale: Decimal;
  active_safety_window: number;
  take_profit_pct: Decimal;
  trailing_tp_callback_pct: Decimal | null;
  stop_loss_pct: Decimal | null;
  stop_after_stop_loss: boolean;
  auto_restart: boolean;
  entry_rsi: RsiFilterConfig | null;
  trend_ema_filter?: TrendEmaFilterConfig | null;
  stop_loss_cooldown_bars?: number;
  base_order_type: MartingaleBaseOrderType;
  post_only_safety: boolean;
  max_position_usdc: Decimal | null;
  min_liquidation_distance_pct: Decimal | null;
}
export type MartingalePhase = 'idle' | 'waiting_entry' | 'active_round' | 'trailing_take_profit' | 'round_settling';
export interface MartingaleRuntimeSummary {
  phase: MartingalePhase;
  round_id: number;
  base_entry_price?: Decimal | null;
  avg_entry_price?: Decimal | null;
  filled_safety_orders: number;
  max_safety_orders: number;
  take_profit_price?: Decimal | null;
  stop_loss_price?: Decimal | null;
  trailing_peak_price?: Decimal | null;
  stop_order_algo_id?: number | null;
  last_rsi?: Decimal | null;
  last_trend_ema?: Decimal | null;
  cooldown_remaining_bars?: number;
  pending_next_round_config?: boolean;
}
export interface ApiResponse<T> { success: boolean; data: T; message?: string }
export interface AuthStatus { initialized: boolean; authenticated: boolean }
export interface GridConfig {
  symbol: string;
  direction: 'LONG' | 'SHORT';
  grid_interval: Decimal;
  order_amount_usdc: Decimal;
  buy_window: number;
  sell_window: number;
  post_only: boolean;
  min_price: Decimal | null;
  max_price: Decimal | null;
  max_position_usdc: Decimal | null;
  pause_on_max_position: boolean;
  cancel_opening_on_max_position: boolean;
  min_liquidation_distance_pct: Decimal | null;
}
export interface Pair {
  strategy_id?: string;
  strategy_type?: StrategyType;
  strategy_name?: string;
  position_side?: 'LONG' | 'SHORT' | string;
  symbol: string;
  scoped: boolean;
  status: Status;
  mode: Mode;
  grid_config: GridConfig;
  martingale_config?: MartingaleConfig | null;
  trend_config?: TrendConfig | null;
  account_scope?: string;
}
export interface CreatedStrategyResponse {
  strategy_id: string;
  symbol: string;
  strategy_type: StrategyType;
}
export interface Order {
  client_order_id: string; order_id: number | null; symbol: string; side: 'BUY' | 'SELL';
  price: Decimal; quantity: Decimal; amount_usdc: Decimal; status: string;
  created_at: string; grid_level: number; is_take_profit: boolean; purpose: 'GRID' | 'TAKE_PROFIT' | 'REMAINDER' | 'REVERSE' | 'MANUAL_CLOSE' | 'LEGACY' | 'UNVERIFIED' | (string & {});
  merge_sources: { client_order_id: string; price: Decimal; quantity: Decimal }[];
}
export interface Trade {
  strategy_id?: string;
  strategy_type?: StrategyType;
  position_side?: string;
  trade_id: string; symbol: string; mode: Mode; side: 'BUY' | 'SELL'; price: Decimal;
  quantity: Decimal; amount_usdc: Decimal; realized_pnl: Decimal; commission: Decimal;
  commission_asset?: string | null;
  pnl_verified: boolean; is_maker: boolean; timestamp: string; note: string;
}
export interface Log { timestamp: string; level: string; message: string }
interface Account {
  asset: string; total_wallet_balance: Decimal; available_balance: Decimal;
  margin_balance: Decimal; unrealized_profit: Decimal; update_time: string;
}
export interface Snapshot {
  generated_at?: string;
  strategy_id?: string;
  strategy_type?: StrategyType;
  strategy_name?: string;
  position_side?: string;
  symbol: string; status: Status; mode: Mode; sync_interval_secs?: number; account_scope?: string; grid_config: GridConfig;
  martingale_config?: MartingaleConfig | null;
  martingale_state?: MartingaleRuntimeSummary | null;
  trend_config?: TrendConfig | null;
  trend_state?: TrendRuntimeSummary | null;
  ticker: { last_price: Decimal; mark_price: Decimal; change_percent_24h: Decimal; high_24h: Decimal; low_24h: Decimal; update_time: string; mark_update_time: string };
  stats: {
    total_trades: number; completed_cycles: number; total_realized_pnl: Decimal;
    total_commission: Decimal; non_quote_commission_trades?: number; pending_pnl_trades: number; total_volume_usdc: Decimal;
    uptime_secs: number; active_buy_orders: number; active_sell_orders: number;
  };
  position: { size: Decimal; entry_price: Decimal; mark_price: Decimal; unrealized_pnl: Decimal; liquidation_price: Decimal; leverage: number };
  account: Account;
  account_cny_rate: { asset: string; cny_per_unit: Decimal; updated_at: string } | null;
  active_orders: Order[]; recent_trades: Trade[]; recent_logs: Log[];
  hourly_trade_stats: { window_start: string; window_end: string; realized_pnl: Decimal; pending_pnl_count: number; buckets: { hour_start: string; buy_count: number; sell_count: number }[] } | null;
}
export type BotSnapshot = Snapshot;
interface AccountSnapshot {
  mode: Mode;
  snapshot: Pick<Snapshot, 'strategy_id' | 'strategy_type' | 'strategy_name' | 'position_side' | 'symbol' | 'status' | 'sync_interval_secs' | 'account_scope' | 'account' | 'account_cny_rate'> & {
    position: Pick<Snapshot['position'], 'size' | 'unrealized_pnl'>;
    ticker: Pick<Snapshot['ticker'], 'mark_price' | 'mark_update_time'>;
  };
}
export interface AccountFrame { generated_at: string; pairs: AccountSnapshot[] }
export interface AccountObservation extends AccountSnapshot { account_observation_stale?: boolean; generated_at_ms?: number; received_at_ms?: number }
export type SocketMessage =
  | { type: 'snapshot'; data: Snapshot }
  | { type: 'accounts'; data: AccountFrame };
interface TodayPnl { window_start: string; window_end: string; groups: { strategy_id?: string; symbol: string; mode: Mode; realized_pnl: Decimal; pending_pnl_count: number }[] }
export interface PairSummary {
  strategy_id?: string;
  strategy_type?: StrategyType;
  strategy_name?: string;
  position_side?: string;
  symbol: string; status: Status; mode: Mode; sync_interval_secs?: number; account_scope?: string; grid_config: GridConfig;
  martingale_config?: MartingaleConfig | null;
  martingale_state?: MartingaleRuntimeSummary | null;
  trend_config?: TrendConfig | null;
  trend_state?: TrendRuntimeSummary | null;
  ticker: Pick<Snapshot['ticker'], 'mark_price' | 'mark_update_time'>;
  position: Pick<Snapshot['position'], 'size' | 'entry_price' | 'mark_price' | 'unrealized_pnl'>;
  stats: Pick<Snapshot['stats'], 'total_realized_pnl' | 'active_buy_orders' | 'active_sell_orders'>;
  today_trade_counts: { window_start: string; window_end: string; buy: number; sell: number } | null;
  account: Account;
  account_cny_rate: Snapshot['account_cny_rate'];
}
export interface Overview { generated_at: string; pairs: { scoped: boolean; mode: Mode; snapshot: PairSummary }[]; recent_trades: Trade[]; today_pnl?: TodayPnl | null }
export interface HistoryAccount { mode: Mode; asset: string; account_id: string | null }
interface HourlySnapshot {
  hour: number;
  groups: (HistoryAccount & { equity: Decimal | null })[];
}
interface DailyAccountGroup {
  mode: Mode;
  asset: string;
  account_id: string | null;
  count: number;
  equity: Decimal | null;
  available: Decimal | null;
  wallet: Decimal | null;
  unrealized: Decimal | null;
}
interface DailyPositionGroup {
  mode: Mode;
  asset: string;
  count: number;
  long: Decimal | null;
  short: Decimal | null;
  total: Decimal | null;
}
interface DailyPositionItem {
  strategy_id?: string;
  strategy_type?: StrategyType;
  position_side?: string;
  symbol: string;
  mode: Mode;
  direction: GridConfig['direction'];
  status: Status;
  size: Decimal;
  entry_price: Decimal;
  mark_price: Decimal | null;
  position_amount: Decimal | null;
  unrealized_pnl: Decimal | null;
}
interface DailyTradeGroup {
  strategy_id?: string;
  strategy_type?: StrategyType;
  position_side?: string;
  symbol: string;
  mode: Mode;
  buy_count: number;
  sell_count: number;
  realized_pnl: Decimal;
  pending_pnl_count: number;
}
export interface DailySnapshot {
  date: string;
  window_start: string;
  window_end: string;
  generated_at: string;
  accounts: DailyAccountGroup[];
  positions: DailyPositionGroup[];
  pair_positions: DailyPositionItem[];
  trades: DailyTradeGroup[];
}
export interface OverviewHistoryData {
  snapshots: HourlySnapshot[];
  current_accounts: HistoryAccount[];
  daily_snapshots?: DailySnapshot[];
}
export interface GlobalConfig {
  version: string;
  paper_initial_balance?: Decimal | null;
  recv_window: number; sync_interval_secs: number; global_max_position_notional: Decimal | null; pause_on_zero_available_margin: boolean; min_available_margin_pct: Decimal | null; has_api_key: boolean; has_api_secret: boolean;
  api_key_preview: string; telegram_enabled: boolean; has_telegram_bot_token: boolean; telegram_chat_id: string;
  ntfy_enabled: boolean; ntfy_server_url: string; ntfy_topic: string; has_ntfy_token: boolean;
}
export interface ServerConfig { version: string; saved: { host: string; port: number }; active: { host: string; port: number } }
export interface MartingaleSweepInput {
  price_deviation_pct: Decimal[];
  step_scale: Decimal[];
  volume_scale: Decimal[];
  take_profit_pct: Decimal[];
}
export interface MartingaleSweepRow {
  price_deviation_pct: Decimal;
  step_scale: Decimal;
  volume_scale: Decimal;
  take_profit_pct: Decimal;
  report: BacktestReport;
}
export interface TrendSweepInput {
  primary_periods: number[];
  secondary_params: Decimal[];
  stop_atr_mults: Decimal[];
  trailing_atr_mults: Decimal[];
}
export interface TrendSweepRow {
  primary_period: number;
  secondary_param: Decimal;
  stop_atr_mult: Decimal | null;
  trailing_atr_mult: Decimal | null;
  report: BacktestReport;
}
export interface BacktestRequest {
  symbol: string;
  strategy_type?: StrategyType;
  direction: GridConfig['direction'] | TrendDirectionMode;
  grid_interval?: Decimal;
  order_amount_usdc?: Decimal;
  buy_window?: number;
  sell_window?: number;
  min_price?: Decimal | null;
  max_price?: Decimal | null;
  max_position_usdc?: Decimal | null;
  pause_on_max_position?: boolean;
  cancel_opening_on_max_position?: boolean;
  martingale_config?: MartingaleConfig;
  martingale_sweep?: MartingaleSweepInput | null;
  trend_config?: TrendConfig;
  trend_sweep?: TrendSweepInput | null;
  interval: string;
  days: number;
  maker_fee_rate?: Decimal;
  taker_fee_rate?: Decimal;
  slippage_bps?: Decimal;
  funding_rate_8h: Decimal;
  capital: Decimal;
}
export interface BacktestReport {
  candles: number;
  fills: number;
  buys: number;
  sells: number;
  realized_pnl: Decimal;
  fees: Decimal;
  funding: Decimal;
  net_realized: Decimal;
  unrealized_pnl: Decimal;
  net_total: Decimal;
  return_pct: Decimal;
  max_drawdown: Decimal;
  max_drawdown_pct: Decimal;
  peak_position_notional: Decimal;
  avg_position_notional: Decimal;
  final_position: Decimal;
  final_entry_price: Decimal;
  final_price: Decimal;
  paused_at_ms: number | null;
  pause_reason: string | null;
  win_rate: Decimal;
  profit_factor: Decimal | null;
  rounds_or_trades: number;
  stop_loss_hits: number;
  total_maker_fees: Decimal;
  total_taker_fees: Decimal;
  buy_hold_return_pct: Decimal;
  buy_hold_max_drawdown_pct: Decimal;
}
export interface BacktestCurvePoint {
  time_ms: number;
  price: Decimal;
  net_total: Decimal;
  realized_net: Decimal;
  unrealized_pnl: Decimal;
  drawdown: Decimal;
  drawdown_pct: Decimal;
  position_notional: Decimal;
}
export interface BacktestResult {
  symbol: string;
  strategy_type: StrategyType;
  direction: GridConfig['direction'] | TrendDirectionMode;
  interval: string;
  days: number;
  capital: Decimal;
  maker_fee_rate: Decimal;
  taker_fee_rate: Decimal;
  slippage_bps: Decimal;
  funding_rate_8h: Decimal;
  start_ms: number;
  end_ms: number;
  last_close_ms?: number;
  tick_size: Decimal;
  step_size: Decimal;
  min_qty: Decimal;
  min_notional: Decimal;
  report: BacktestReport;
  curve: BacktestCurvePoint[];
  sweep_rows?: MartingaleSweepRow[] | null;
  trend_sweep_rows?: TrendSweepRow[] | null;
  cached_klines: boolean;
  warnings: string[];
}
