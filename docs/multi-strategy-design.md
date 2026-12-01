# BinanceBot 多策略架构与新增量化策略设计方案

> 状态：已定稿（已完成架构、代码与安全边界双轮审阅，准备按五阶段逐步实施）

---

## 1. 背景调研与策略选型结论

### 1.1 现有系统底座能力盘点

通过盘点当前仓库结构，BinanceBot 的优势与约束如下：

| 维度 | 现状与优势 | 当前限制与待扩展点 |
| :--- | :--- | :--- |
| **交易市场** | 币安 USDⓈ-M 永续合约，已封装 REST 限流器（[rate_limit](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/rate_limit/mod.rs)）、签名、精度校验（[precision](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/precision/mod.rs)） | 当前强制**单向持仓模式（`BOTH`）**（[model](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/model/mod.rs)）；未接入现货 API |
| **行情数据** | 多路复用 WS（[market_hub.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/ws/market_hub.rs)）支持 `@ticker` 与 `@markPrice@1s`，最大 100 合约；回测模块（[data.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/backtest/data.rs)）已具备 `/fapi/v1/klines` 拉取能力 | 尚未订阅实时 `@kline_<interval>` 流；尚无共享技术指标计算模块；暂不依赖盘口深度 `@depth` |
| **订单与对账** | 支持 `LIMIT`（`GTX` Post-Only / `GTC`）、`MARKET`、批量下撤单（[endpoints.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/endpoints.rs)）以及基于 `OrderEvidenceBook` 的断线/重启强对账（[evidence.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/evidence.rs)） | 尚无 `STOP_MARKET` 等条件单下/改/撤/对账链路；`OrderEvidenceBook` 与 [GridTradingEngine](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/mod.rs) 紧耦合；[BinanceOrderResponse](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/model/mod.rs) 尚未解析 `positionSide` |
| **运行时与配置** | 具备独立的模拟盘（Paper）、实盘（Live）、全局仓位/保证金风控（[state](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/server/state/mod.rs)）、SQLite WAL 持久化（[db](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/db/mod.rs)） | 配置（[config](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/config/mod.rs)）、运行时（[pair_setup.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/runtime/pair_setup.rs)）、API 路由（[routes](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/server/routes/mod.rs)）均以 `symbol` 为唯一主键，且直连网格引擎 |
| **通知与控制台** | Telegram 与 ntfy 双通道同步（[telegram](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/telegram/mod.rs)、[ntfy](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/ntfy/mod.rs)）；Web 控制台支持回测与预览（[DESIGN.md](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/DESIGN.md)） | 前端表格、预览、卡片目前假定所有策略都是固定间距网格 |

### 1.2 市面主流策略适配度评估与选型

1. **纳入本方案（第一梯队，纯合约高契合、收益结构互补）**：
   - **合约马丁格尔（Futures Martingale / DCA）**：轮次制逆势分批加仓拉低均价、整体均价止盈清仓。纯价格驱动、高度复用现有 Post-Only 挂单与强对账体系，同时利用新增的 K 线模块支持可选 RSI 首单过滤与硬止损保护。
   - **趋势跟踪（CTA）**：基于 K 线收盘评估突破/均线/超级趋势信号，配合 ATR 止损与移动止盈。与现有相邻网格形成核心互补：**网格吃震荡回撤单边，趋势吃单边回撤震荡**，组合运行可平滑整体权益曲线。
2. **暂缓/不纳入项说明**：
   - **资金费率期现套利**：需接入币安现货 API、资金划转及期现双腿原子对冲，跨市场工程复杂度过高；若后续需要，可将资金费率作为**过滤因子**优先叠加到趋势/马丁策略中。
   - **统计套利 / 配对交易（Pairs Trading）**：需多币种跨腿原子协调与瘸腿恢复机制，偏离当前单策略实例独立运行模型。
   - **高频做市（Avellaneda-Stoikov / OBI）**：普通账户无做市商负费率返佣，实盘很难覆盖 Taker/逆向选择损耗，且需全量 L2 盘口基础设施。

---

## 2. 核心架构决策：全量迁移至币安双向持仓模式（Hedge Mode）

### 2.1 持仓模式与策略隔离原则

为支持同一交易对上并行运行不同方向或不同范式的策略（例如 `BTCUSDC` 同时运行一个做多网格和一个做空马丁），同时杜绝同腿多策略虚拟分账导致的实盘对账歧义，系统做出如下硬性架构约定：

1. **全量迁移至双向持仓模式（Hedge Mode）**：
   - 放弃对单向持仓模式（`BOTH`）的兼容。
   - 替换现有 [src/exchange/model/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/model/mod.rs) 中的 `ONE_WAY_POSITION_ERROR`，改为强制校验交易所账户为双向持仓模式。
   - **启动与实盘前置校验**：在实盘策略初始化、恢复运行及周期性对账前，通过币安接口 `GET /fapi/v1/positionSide/dual` 检查 `dualSidePosition` 字段：
     - 若返回 `true`：允许实盘运行；
     - 若返回 `false` 或查询失败：立即将受影响的实盘策略安全置为 `PAUSED`，记录明确日志，并通过 Telegram / ntfy 发送高优先级告警，提示用户在币安合约设置中切换为「双向持仓模式」后再恢复（系统不自动替用户改账户模式，避免与交易所已有手工单/仓位冲突）。
2. **仓位腿（`PositionLegScope`）1:1 独占模型**：
   - 引入策略唯一标识符 `strategy_id`（替代此前仅以 `symbol` 定位策略实例）。
   - 每个策略实例声明其占用的仓位腿 `PositionLegScope`：
     - `Long`：仅操作 `positionSide = LONG`；
     - `Short`：仅操作 `positionSide = SHORT`；
     - `Both`：同时控制 `LONG` 与 `SHORT`（如双向反手型 CTA 趋势策略）。
   - **冲突校验（配置保存与运行时注册双拦截）**：同一 `symbol` 下，不允许两个策略同时占用 `LONG` 腿，也不允许两个策略同时占用 `SHORT` 腿；若存在 `Both` 策略，则该 `symbol` 下不得存在其他策略。从而确保**每条交易所真实仓位腿与本地单一策略实例 1:1 严格对应**。

### 2.2 存量实盘破坏性升级运维手册

> [!WARNING]
> **币安合约强制限制**：只要账户中存在**任意未平仓持仓或活跃挂单**，币安将拒绝切换单向/双向持仓模式（接口报错 `-4068`）。本升级不提供单向模式的过渡期“只平不开”运行态，因此存量实盘升级必须按以下标准步骤操作：

1. **升级前清仓与撤单**：在旧版本控制台执行「全部暂停」，撤销所有实盘交易对的挂单，并手动或通过控制台结清全部实盘持仓（确保交易所 `positionRisk` 与 `openOrders` 均为空）。
2. **切换交易所账户模式**：登录币安合约网页/App，在「合约设置 → 持仓模式」中将账户从「单向持仓」切换为「**双向持仓（Hedge Mode）**」。
3. **部署并启动新版**：备份现有 SQLite 数据库文件后启动新版本服务；系统将自动执行 SQLite 迁移，并在启动时校验 `dualSidePosition == true`。
4. **验证与恢复运行**：确认日志与控制台无持仓模式告警后，再按需逐个恢复策略运行（迁移后的旧网格在校验通过前保持安全校验/暂停状态，由管理员核对后恢复）。

### 2.3 同 `symbol` 双策略并行的挂单与对账隔离

在双向持仓下，币安 `GET /fapi/v1/openOrders?symbol=XXX` 会**同时返回该币对 `LONG` 腿和 `SHORT` 腿的全部挂单**。若不严格过滤，两个同币对策略会把彼此的挂单误判为“未受管/越界单”而误撤或冲突停机。因此强制约定：

1. **`BinanceOrderResponse` 补全 `positionSide`**：在 [src/exchange/model/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/model/mod.rs) 为 `BinanceOrderResponse` 增加 `#[serde(rename = "positionSide", default)] pub(crate) position_side: Option<String>`，并在 `matches_identity` / `matches_snapshot` 与实盘快照校验中纳入比对。
2. **双层归属过滤**：对账（[reconciliation.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/reconciliation.rs)）、冲突扫描、批量撤单在读取 `openOrders(symbol)` 后，必须**先按当前策略声明的 `PositionLegScope`（`LONG` / `SHORT`）过滤订单的 `positionSide`**，再结合本地 `strategy_id` 持久化账本与 `clientOrderId` 前缀判定受管归属。任何属于对侧 `positionSide` 的订单对当前单腿策略完全不可见，严禁触碰或撤销。

### 2.4 既有“一键反手”与全局风控口径适配

1. **网格一键反手（[reverse_trade.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/reverse_trade.rs)）适配**：
   - **前置独占冲突检查**：当 `LONG` 网格触发一键反手至 `SHORT` 时，先校验当前 `symbol` 的目标 `SHORT` 腿是否空闲；若已被同币对另一个策略（如空头马丁）占用，直接拒绝反手并返回明确错误提示，禁止越界操作。
   - **双向平开顺序**：校验通过后，严格按「撤本策略当前腿全部挂单 → 市价平掉当前腿（如 `SELL + LONG`）→ 确认当前腿持仓归零 → 原子更新配置 `direction` 与 `position_side` → 市价开出新方向腿（如 `SELL + SHORT`）」顺序执行。
2. **全局敞口与强平距离风控口径（[global_risk.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/server/state/global_risk.rs)）**：
   - **`global_max_position_notional` 采用 Gross 口径**：同一币对同时持有 `LONG` 1000 USDC 与 `SHORT` 1000 USDC 时，全局总敞口按**全账户所有策略持仓绝对名义金额之和（`1000 + 1000 = 2000 USDC`）**计算，不因多空对锁而互相抵消，以保守防范双边同时爆量占满保证金与触及杠杆上限。
   - **`min_liquidation_distance_pct` 对冲边界**：币安全仓双向对冲持仓下，交易所返回的 `liquidationPrice` 可能变为 `0`（完全锁仓或强平线被推远）或随另一腿增减而跳变。沿用“仅当存在持仓且交易所返回有效正 `liquidationPrice > 0` 时激活保护”的逻辑，并在控制台风控说明中提示双向对冲对强平价的影响。
3. **风控撤单 / 暂停与 `STOP_MARKET` 保护分层**：
   - 全局风控（`GlobalPositionLimit` / `min_available_margin_pct`）、单策略 `min_liquidation_distance_pct` 以及普通 `Pause` **仅撤销开仓/加仓单**（网格开仓单、马丁安全单），**必须保留交易所 `STOP_MARKET` 硬止损单与减仓止盈单**，严禁在市场极端波动触发风控时拆掉持仓保护。
   - 手工「撤单并暂停（`CancelAll`）」默认仅撤普通限价挂单、保留 `STOP_MARKET`；若要彻底清仓退场，需通过独立的「市价平仓并撤全部单（`close_round` / `close_position`）」操作执行，并沿用 [control.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/server/routes/control.rs) 的 `expected_mode` 等乐观并发校验与二次确认。
4. **`Both` 策略异常双腿保护**：
   - [PositionInfo](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/types/position.rs) 补充 `position_side` 字段；对 `PositionLegScope::Both` 策略建立硬不变量——若对账发现该币对 `LONG` 与 `SHORT` 持仓同时非零（例如外部手工干预或异常并发导致），立即判定为外部持仓异常，安全置为 `PAUSED` 并推送 Telegram / ntfy 高优先级告警。

### 2.5 币安双向持仓 API 关键变更与坑点清单

| 改造点 | 原单向模式（`BOTH`） | 目标双向模式（`LONG` / `SHORT`） | 涉及代码位置 |
| :--- | :--- | :--- | :--- |
| **下单参数 `positionSide`** | 省略或 `BOTH` | **必须显式传递** `positionSide=LONG` 或 `positionSide=SHORT` | [endpoints.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/endpoints.rs) |
| **平仓参数 `reduceOnly`** | 平仓单必须传 `reduceOnly=true` | **严禁传递 `reduceOnly`**（币安双向模式下传 `reduceOnly=true` 会直接报 `-1106` 参数错误拒单） | [endpoints.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/endpoints.rs) |
| **开/平仓方向语义** | 由当前净持仓与 `side` 推断 | 严格由 `(side, positionSide)` 组合决定：`BUY+LONG` 开多、`SELL+LONG` 平多、`SELL+SHORT` 开空、`BUY+SHORT` 平空 | 订单构造与对账模块 |
| **挂单响应解析与隔离** | 未解析 `positionSide`，按 `symbol` 扫描全部挂单 | 解析 `BinanceOrderResponse.position_side`；按 `(symbol, position_side)` 严格隔离策略可见挂单 | [model](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/model/mod.rs)、[reconciliation.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/reconciliation.rs) |
| **持仓风险查询** | `one_way_position()` 仅允许 1 条 `BOTH` 记录 | `GET /fapi/v2/positionRisk` 返回每个 `symbol` 最多 2 条记录（`LONG` 与 `SHORT`），需按 `(symbol, position_side)` 索引 | [endpoints.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/endpoints.rs)、[position_cache](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/position_cache/mod.rs) |
| **User Data Stream** | 仅按 `symbol` 分发 `ACCOUNT_UPDATE` / `ORDER_TRADE_UPDATE` | `ACCOUNT_UPDATE` 的 `P` 列表含 `ps`（`LONG`/`SHORT`），`ORDER_TRADE_UPDATE` 含 `ps`，需按 `(symbol, position_side)` 路由至对应策略实例 | [user_data.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/ws/user_data.rs) |

---

## 3. 通用多策略框架抽象设计

### 3.1 总体模块架构

```mermaid
flowchart TB
    subgraph ConfigRuntime["配置与运行时层"]
        AC["AppConfig (全局连接 / 全局风控 / 通知)"]
        SC["StrategyInstanceConfig (strategy_id, symbol, StrategyConfig)"]
        TR["TradingRuntime (按 strategy_id 托管任务与腿冲突校验)"]
        AC --> SC --> TR
    end

    subgraph DataHub["共享行情与账户数据中心"]
        MH["MarketStreamHub (@ticker, @markPrice@1s, @kline_interval)"]
        UH["UserDataHub (listenKey, ORDER_TRADE_UPDATE, ACCOUNT_UPDATE)"]
        CACHES["AccountCache / PositionCache (按 symbol + positionSide 索引)"]
    end

    subgraph EngineCore["多策略统一执行引擎层"]
        CORE["src/strategy/core (ExecutionContext, OrderEvidenceBook, PaperBroker, RiskGuards)"]
        GE["GridEngine (含专属 pair_intents / remainder_plans)"]
        ME["MartingaleEngine (轮次状态机 + 专属策略状态)"]
        TE["TrendEngine (CTA 信号状态机 + 专属策略状态)"]
        GE --> CORE
        ME --> CORE
        TE --> CORE
    end

    subgraph StorageUI["持久化 / 接口 / 通知"]
        DB["SQLite (按 strategy_id 隔离订单/成交/模拟子账本/策略状态)"]
        API["Axum HTTP + WS (/api/strategies/:id/...)"]
        NOTIF["Telegram & ntfy 双通道同步通知"]
        FE["React 控制台 (概览 / 策略配置与预览 / 回测)"]
    end

    TR --> EngineCore
    DataHub --> EngineCore
    EngineCore --> StorageUI
```

### 3.2 配置模型演进（`src/config/mod.rs`）

从 `TradingPairConfig { symbol, grid }` 演进为以策略实例为核心的多态配置结构：

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyInstanceConfig {
    /// 稳定唯一标识：新建策略统一生成不可复用的随机短 ID（如 `st_a1b2c3d4e5`）；
    /// 迁移老数据时按无冒号格式确定性生成（如 `grid_solusdc_long`）
    pub id: String,
    pub symbol: String,
    /// 可选用户自定义备注名称（例如 "BTC 1h 海龟"）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// 策略类型与专属参数
    pub strategy: StrategyConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StrategyConfig {
    Grid(GridConfig),
    Martingale(MartingaleConfig),
    Trend(TrendConfig),
}
```

- **共享全局配置不变**：`ExchangeConfig`（API Key / Secret、时间窗、同步间隔）、`ServerConfig`、`TelegramConfig`、`NtfyConfig`、以及 `global_max_position_notional`、`pause_on_zero_available_margin`、`min_available_margin_pct` 仍保持全局共享。
- **`strategy_id` 不可复用约束**：新建策略统一使用不可复用的 URL 安全随机短 ID（如 `st_<10位随机字符>`），避免在 `/api/strategies/:id/...` 路径中出现特殊字符，也彻底杜绝「删除策略后重添同币对同类型策略导致历史成交/清理记录幽灵复活」的问题；迁移老数据时采用无冒号格式（如 `grid_solusdc_long`）。
- **配置边界与持仓期间热修改规则**：
  - 已创建的策略实例不允许跨 `type` 变更（例如不能将运行中的网格直接编辑成马丁），若要切换策略类型需新建策略实例。
  - **马丁格尔热修改边界**：明确划分为「立即生效项」（`take_profit_pct`、`trailing_tp_callback_pct`、`stop_loss_pct`、`auto_restart`、`stop_after_stop_loss`）与「下一轮生效项」（`base_order_usdc`、`safety_order_usdc`、`price_deviation_pct`、`step_scale`、`volume_scale`、`max_safety_orders`、`entry_rsi`），前端配置表单需给出清晰标注，禁止在持仓轮次中途重排已有安全单阶梯。
  - **CTA 趋势热修改边界**：止损/移动止盈参数支持持仓中热生效；**切换趋势模板或修改 `kline_interval` 仅允许空仓时保存**（持仓中提交修改时后端拦截并返回明确中文提示，引导用户先平仓或暂停结清）。

### 3.3 共享执行底座边界（`src/strategy/core/`）

为避免新策略复制粘贴 [src/strategy/grid/](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/grid/mod.rs) 中经过充分验证的资金安全代码，同时**不强行扭曲不同策略的私有业务语义**，严格界定“下沉共享 vs 策略专属”边界：

1. **下沉至通用底座（`src/strategy/core/`）的组件**：
   - `ExecutionContext`：统一封装 `BinanceFuturesClient` 下撤查单、`ExchangeSubmissionGuard`、`OrderEvidenceBook`（初始响应快照、身份观测、终态分歧持久化落盘与崩溃后 `lookup_order_by_client_id` 恢复）、`fill_reconciler`（[fill_reconciler.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/fill_reconciler.rs)）盈亏与手续费异步补偿、User Data 推送合流与定时同步框架。
   - `PaperBroker`：统一模拟盘撮合与状态更新，支持 `LIMIT`（Post-Only/GTC）、`MARKET` 与 `STOP_MARKET`（标记价触发），并将成交写入按 `strategy_id` 隔离的 `PaperLedger`。
   - `RiskGuardEvaluator`：统一执行单策略 `max_position_usdc`、`min_liquidation_distance_pct`，以及跨所有策略实例的 `GlobalPositionLimit` 与 `min_available_margin_pct` 保护。
   - **锁顺序与限流契约不变**：严格保持 [src/server/state/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/server/state/mod.rs) 的锁序（`snapshot_scope_lock -> trade_commit_lock -> 叶子状态锁`）和 [endpoints.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/client/endpoints.rs) 的 `RequestClass` 优先级（平仓单 `ClosingOrder` 与撤单 `Critical` 优先于开仓单 `OpeningOrder`）。
2. **保持策略各自私有、不混入通用底座的组件**：
   - **网格专属**：`pair_intents`（相邻格开平配对意图）、`remainder_plans`（网格残余结算状态机）、`window_prune`（网格滑动窗口）。
   - **马丁格尔专属**：轮次状态、安全单序列进度与均价追踪逻辑。
   - **CTA 趋势专属**：K 线信号状态机、ATR 止损距离计算与移动止盈极值追踪。
   - 通用订单持久层统一维护 `managed_orders` 与 `OrderEvidenceBook`（按 `strategy_id` 隔离），各策略私有的结构化状态各自持久化。

### 3.4 交易所条件单基础设施（`STOP_MARKET` 硬止损兜底）

马丁格尔与 CTA 趋势策略均需要**在交易所挂载 `STOP_MARKET` 作为断网/宕机硬止损兜底**。实盘接入必须处理以下三项关键设计：

1. **优先采用 `closePosition=true` 消除改单裸奔窗口**：
   - 因每个运行中的策略 1:1 独占整条 `(symbol, positionSide)` 腿，在条件单支持的情况下，优先评估使用 `STOP_MARKET` + `closePosition=true` + `workingType=MARK_PRICE`（触发时自动全平该 `positionSide` 腿全部持仓）。
   - **核心收益**：马丁安全单在急跌插针瞬间连续成交加仓时，持仓数量变化**无需频繁撤旧挂新止损单**，从根本上消除“先撤旧单 → 挂新单”间隙的无止损裸奔窗口；仅当止损价格本身需要移动（例如 CTA 上移移动止损、或马丁新开下一轮）时才更新止损单。
   - **安全替换规则**：由于币安对同币对同 `positionSide` 的 `closePosition=true` 条件单存在唯一性或共存限制，若需修改止损价：先尝试挂新价止损单（若平台允许双挂，待新单确认后再撤旧单；若平台限制仅允许 1 笔 `closePosition=true`，则采用显式“撤旧 → 立即挂新 → 若挂新失败进入 `-2021` 降级或安全暂停”的原子事务步骤）。
2. **`-2021`（Order would immediately trigger）立即降级兜底**：
   - 开仓、加仓或移动止损下单瞬间，若行情标记价已经越过计算出的止损触发价，币安会直接以 `-2021` 拒挂 `STOP_MARKET`。
   - **硬性处理规则**：遇到 `-2021` 或下单前发现当前标记价已击穿止损线，引擎**严禁静默忽略或进入空等重试**，必须立即在本地发送对应 `positionSide` 的 `MARKET` 市价平仓单止损，并在确认平仓后按策略配置决定进入暂停或下一轮。
3. **现行条件单 API 与 WS 推送链路核实项（阶段 2 前置确认）**：
   - 币安 USDⓈ-M 合约近年来对条件单有传统 `/fapi/v1/order` 与新版 Algo Order 接口（`/fapi/v1/algoOrder`）之分。阶段 2 编码前须对照现行币安官方 USDⓈ-M API 文档确认：
     - REST 下单、查询挂单（`/fapi/v1/openOrders` vs `/fapi/v1/openAlgoOrders`）与撤单路径；
     - **User Data Stream 推送事件类型**：若条件单走 Algo Order，需同步在 [user_data.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/ws/user_data.rs) 中适配对应的条件单状态更新事件（如 `ALGO_UPDATE` 与常规 `ORDER_TRADE_UPDATE`）以及模拟盘 `PaperBroker` 的等价触发逻辑。
4. **多策略 `clientOrderId` 编码规范**：
   - 保持 ≤ 36 字符且仅含 `[a-zA-Z0-9_-]`：
     - 网格：`gb_<side>_<uuid30>`（延续现有格式）
     - 马丁：`mb_`（首单）、`ms_<idx>_`（安全单）、`mtp_`（止盈）、`msl_`（硬止损）
     - CTA：`te_`（开仓）、`tx_`（平仓）、`tsl_`（硬止损）
   - `strategy_id`、用途标签与轮次索引同时写入本地订单持久化表 `managed_orders`，重启对账不依赖解析长字符串。

### 3.5 实时 K 线流与 `Decimal` 指标库

1. **`MarketStreamHub` 扩展与限流控制（[market_hub.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/ws/market_hub.rs)）**：
   - 现有 `combined_stream_url` 将所有流拼接在 URL 查询串中（上限 `MAX_COMBINED_SYMBOLS = 100`）。叠加上 `@kline_<interval>` 后 URL 易超长，因此将 K 线流改为**连接建立后通过 WS `SUBSCRIBE` / `UNSUBSCRIBE` 消息分批动态增减**（或为 K 线流设立独立的多路复用连接），按全局所有策略所需的 `(symbol, interval)` 去重共享。
   - **冷启动预热与缺口回补限并发**：
     - 启动或重连时按 `(symbol, interval)` **去重共享同一份 K 线环形缓冲区**（同一币对同周期即使多策略共用也只请求一次 REST `/fapi/v1/klines`）；
     - 预热请求必须经过现有的 [RateLimiter](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/exchange/rate_limit/mod.rs) 并限制并发数（如并发 ≤ 4），避免多策略同时启动瞬间打爆币安权重限制；
     - WS 重连后自动检测 K 线时间戳缺口并用 REST 补齐缺失收盘 K 线。
2. **共享技术指标库（新建 `src/strategy/indicators/`）**：
   - **严守 `AGENTS.md` 数值规范**：所有价格、真实波幅、移动平均、RSI 与指标阈值全部使用 `rust_decimal::Decimal` 实现（禁止 `f64` 交易计算，确保回测与实盘完全一致）。
   - 提供 O(1) 增量更新与全量序列计算接口，首期内置：**EMA**、**RMA / ATR**、**Donchian Channel**、**Supertrend**、**RSI**。

---

## 4. 策略一：合约马丁格尔（Futures Martingale / DCA）详细设计

### 4.1 策略定位与方向模型

- **适用行情**：宽幅震荡或趋势中的阶段性回调反弹。
- **仓位腿占用**：单腿策略，支持 `Long`（越跌越买、反弹均价止盈）或 `Short`（越涨越空、回落均价止盈）。同一币对可同时配置一个做多马丁和一个做空马丁。
- **与相邻网格的差异**：网格在每一格独立配对平仓；马丁格尔按**轮次（Round）**运作，逆势加仓拉低持仓均价，反弹至「整体均价 ± 止盈比例」后一次性平掉整轮仓位。

### 4.2 轮次状态机

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> WaitingEntry: "开启 RSI 过滤且当前未满足阈值"
    Idle --> ActiveRound: "无过滤条件或已满足入场条件，开出首单"
    WaitingEntry --> ActiveRound: "K线收盘 RSI 满足阈值，下首单"
    ActiveRound --> ActiveRound: "安全单成交，重算均价并更新止盈单"
    ActiveRound --> TrailingTakeProfit: "启用追踪止盈且价格触及激活线"
    TrailingTakeProfit --> RoundSettling: "价格从极值回撤达到 callback_pct，市价平仓"
    ActiveRound --> RoundSettling: "固定止盈单成交 OR STOP_MARKET 硬止损触发"
    RoundSettling --> Idle: "确认空仓且 auto_restart = true，准备下一轮"
    RoundSettling --> Paused: "stop_after_round = true 或触发硬止损且配置止损后暂停"
```

> 说明：由于校验规则强制 `trailing_tp_callback_pct < take_profit_pct`，进入 `TrailingTakeProfit` 后其回撤平仓位严格位于当前持仓均价的盈利侧，因此在触发平仓前不会跌回安全单区间，状态机无需也禁止回退到 `ActiveRound` 继续加仓。

### 4.3 核心参数配置与安全校验（`MartingaleConfig`）

| 字段名 | 类型 | 含义与强制校验约束 |
| :--- | :--- | :--- |
| `direction` | `Long \| Short` | 策略方向，决定占用 `LONG` 或 `SHORT` 仓位腿 |
| `base_order_usdc` | `Decimal` | 首单名义金额（> 0，且满足合约最小下单量/最小名义金额） |
| `safety_order_usdc` | `Decimal` | 第 1 笔安全单基础金额（> 0） |
| `max_safety_orders` | `usize` | 最大安全单数量（`1..=15`） |
| `price_deviation_pct` | `Decimal` | 首单后第 1 笔安全单的价格偏离百分比（> 0） |
| `step_scale` | `Decimal` | 安全单间距乘数（`≥ 1.0`） |
| `volume_scale` | `Decimal` | 安全单金额倍投乘数（`≥ 1.0`） |
| `active_safety_window` | `usize` | 预挂到盘口的活跃安全单窗口数量（默认 `3..=5`，吃单后向下顺延补挂） |
| `take_profit_pct` | `Decimal` | 相对当前持仓均价的止盈百分比（> 0；低于预估双边手续费时在界面显示黄色风险警告） |
| `trailing_tp_callback_pct` | `Option<Decimal>` | 可选追踪止盈回撤百分比；若设置则强制校验 **`0 < trailing_tp_callback_pct < take_profit_pct`** |
| `stop_loss_pct` | `Option<Decimal>` | 轮次硬止损百分比（固定以**首单成交价 $P_0$** 为基准）；若设置则强制校验 **`stop_loss_pct > D_N`**（大于最后一档安全单累计偏离），避免深档安全单永远无法触发 |
| `stop_after_stop_loss` | `bool` | 触发硬止损后是否自动暂停策略（默认 `true`） |
| `auto_restart` | `bool` | 止盈结清一轮后是否自动开启下一轮 |
| `entry_rsi` | `Option<RsiFilterConfig>` | 可选首单 RSI 过滤：`interval`、`period`、`threshold`（多头 `< threshold`，空头 `> threshold`） |
| `base_order_type` | `Market \| Limit` | 首单下单方式（默认 `Market`；选 `Limit` 时按当前盘口参考价挂单） |
| `post_only_safety` | `bool` | 安全单是否强制 Post-Only（`GTX`，默认 `true`） |
| `max_position_usdc` | `Option<Decimal>` | 单策略最大名义持仓限制 |
| `min_liquidation_distance_pct` | `Option<Decimal>` | 强平距离保护，触发时撤除未成交安全单但保留止盈与硬止损单 |

- **做多价格下界硬校验**：做多方向下强校验最大累计偏离 $D_N < 95\%$，确保所有计划安全单价格 $P_k > 0$ 且高于合约 `min_price`。
- **热修改生效约定**：持仓期间修改 `take_profit_pct`、`trailing_tp_callback_pct`、`stop_loss_pct`、`auto_restart`、`stop_after_stop_loss` 立即作用于当前轮次并按需刷新止盈/止损单；`base_order_usdc`、`safety_order_usdc`、`price_deviation_pct`、`step_scale`、`volume_scale`、`max_safety_orders`、`entry_rsi` 均在下一轮开仓时生效（见 3.2 节）。

### 4.4 安全单阶梯与均价数学模型（全程 `Decimal`）

设首单成交价为 $P_0$，方向符号 $s = +1$（做多）或 $s = -1$（做空）。第 $k$ 笔安全单（$k = 1, \dots, N$）相对于首单的累计偏离比例 $D_k$ 与下单名义金额 $V_k$：

- 间距递推（$D_0 = 0$）：
  $$D_k = D_{k-1} + \text{price\_deviation\_pct} \times \text{step\_scale}^{k-1}$$
- 触发价格（按合约 `tick_size` 规整）：
  $$P_k = P_0 \times \left(1 - s \cdot \frac{D_k}{100}\right)$$
- 单档名义金额与数量（按合约 `step_size` 规整）：
  $$V_k = \text{safety\_order\_usdc} \times \text{volume\_scale}^{k-1}, \quad Q_k = \text{round\_qty}\left(\frac{V_k}{P_k}\right)$$
- 轮次整体持仓均价与止盈触发价：
  $$\bar{P} = \frac{\sum_{i=0}^{m} P_i \cdot Q_i}{\sum_{i=0}^{m} Q_i}, \quad P_{\text{tp}} = \bar{P} \times \left(1 + s \cdot \frac{\text{take\_profit\_pct}}{100}\right)$$

### 4.5 订单执行与重启恢复

1. **防漏单与均价重算**：
   - 首单成交后，按配置挂出当前窗口内的 Post-Only 安全单，并立即按本轮 $P_0$ 与 `stop_loss_pct` 挂出 `STOP_MARKET`（优先 `closePosition=true`）作为硬止损兜底（若触发 `-2021` 立即市价平仓）。
   - 每当安全单成交，立即按实际成交价与数量重算 $\bar{P}$ 与 $Q_{\text{total}}$：
     - 若未开启追踪止盈：撤旧止盈限价单，挂出按新 $\bar{P}$ 和 $Q_{\text{total}}$ 计算的新止盈单；
     - 若止损采用 `closePosition=true` 且触发价固定为相对 $P_0$，则**无需改挂止损单**，无任何真空窗口（仅当条件单不支持 `closePosition=true` 而需按数量挂单时，才走原子替换并防 `-2021`）。
2. **重启恢复**：从 SQLite `strategy_runtime_state` 表与交易所真实 `LONG`/`SHORT` 持仓及挂单恢复当前 `round_id`、首单价格 $P_0$、已成交安全单序号集合、追踪止盈极值与关联止损/止盈单 ID；若真实持仓与本地轮次记录出现不可调和偏差，触发安全暂停等待人工核对。

---

## 5. 策略二：趋势跟踪（CTA）详细设计

### 5.1 策略定位与方向模型

- **适用行情**：单边上涨或单边下跌的趋势行情。
- **仓位腿占用**：支持配置为 `Long`（只做多，平仓后空仓观望）、`Short`（只做空）或 `Both`（双向反手，独占该币对多空双腿）。
- **双向反手安全顺序**：当 `direction = Both` 且多头持仓期间出现做空信号时，严格执行**撤旧 `STOP_MARKET` 止损单 → 市价平掉 `LONG` 腿 → 确认 `LONG` 持仓归零 → 市价开出 `SHORT` 腿并立即挂新 `STOP_MARKET` 止损单**（遇 `-2021` 立即市价止损），禁止双腿同时持仓。

### 5.2 统一 K 线信号流、恢复防追高与内置 3 套模板

- **信号评估时机**：统一在 **K 线收盘（WS `@kline` 事件中 `k.x == true`）** 时触发指标更新与入场/离场信号评估，避免盘中影线反复触发假信号。
- **暂停恢复防追旧信号 & 重启防重入**：
  - 在 `strategy_runtime_state` 持久化 `last_processed_kline_close_ms`，进程重启时绝不重复执行已处理过的同一根历史收盘 K 线；
  - 当策略被手动暂停（`PAUSED`）后再恢复（`RUNNING`）时，仅用 REST 补齐指标序列用于计算后续数值，**默认忽略暂停期间已经收盘的历史交叉/突破信号**，等待恢复后的下一根新收盘 K 线再评估开仓，防止刚恢复就追高/杀跌。
  - **热修改限制**：持仓期间仅允许调整止损与移动止盈参数；切换模板或修改 `kline_interval` 仅允许空仓时保存（见 3.2 节）。
- **风控评估时机**：持仓期间每次收到 `@markPrice@1s` 实时更新时立即检查本地移动止盈线与保护条件。

内置 3 套经典模板（通过 `TrendTemplateConfig` 枚举选择）：

1. **唐奇安通道突破（Donchian / 海龟法则）**：
   - 参数：`entry_period`（如 20）、`exit_period`（如 10）、可选趋势过滤 `filter_ema_period`（如 `Some(100)`）。
   - 入场：前一根收盘价高于过去 `entry_period` 根最高高点 → 做多；低于最低低点 → 做空。
   - 离场：持多时收盘跌破过去 `exit_period` 根最低低点（或触发止损/移动止盈）→ 平多；持空对称。
2. **双 EMA 均线交叉（Dual EMA Crossover）**：
   - 参数：`fast_period`（如 12）、`slow_period`（如 26）、`min_spread_pct`（最小偏离过滤）、`cooldown_bars`（平仓后冷却 K 线数）。
   - 入场/离场：快线上穿慢线且超过 `min_spread_pct` → 做多；下穿对称。
3. **超级趋势（Supertrend）**：
   - 参数：`atr_period`（如 10）、`multiplier`（如 `3.0`）、`stop_mode: SupertrendBand | FixedAtrMult | TighterOfBoth`（显式配置「跟随 Supertrend 动态轨道止损」、「独立 `stop_atr_mult` 止损」或「两者取较严者」，消除参数歧义）。
   - 入场/离场：Supertrend 方向由跌转涨 → 做多；由涨转跌 → 做空（或平多）。

### 5.3 仓位计算模式（`TrendSizingMode`）

所有模式最终下单数量均受合约步长 `step_size`、最小下单量与 `max_position_usdc`（以及全局敞口风控）限制：

1. **固定名义金额（`FixedNotional { order_usdc }`）**：按 `order_usdc / entry_price` 计算目标合约数量。
2. **按单笔风险定仓（`FixedRiskAtr { risk_usdc, atr_period, stop_atr_mult, max_position_usdc }`）**：
   - 根据入场时刻最新 ATR 计算止损距离：$\Delta P_{\text{stop}} = \text{ATR} \times \text{stop\_atr\_mult}$
   - 反推目标持仓数量：$Q_{\text{target}} = \frac{\text{risk\_usdc}}{\Delta P_{\text{stop}}}$
   - **安全上限钳制**：若 $Q_{\text{target}} \times P_{\text{entry}} > \text{max\_position\_usdc}$，强制按 `max_position_usdc / P_entry` 截断。

### 5.4 开平仓与双层止损 / 移动止盈机制

1. **开平仓执行**：突破或交叉信号触发后默认使用 `MARKET` 市价单立即成交，避免突破行情踏空。
2. **双层保护止损**：
   - **硬止损（交易所 `STOP_MARKET`）**：开仓成交后立即按初始止损价挂出对应 `positionSide` 的 `STOP_MARKET`（优先 `closePosition=true`）兜底；若遇 `-2021` 立即本地市价止损平仓。
   - **移动止盈 / 追踪止损（本地引擎 + 交易所同步）**：
     - 可选配置激活阈值（`trailing_activation_pct` / `trailing_activation_atr_mult`）与回撤宽度（`trailing_callback_pct` / `trailing_atr_mult`）；
     - 持仓期间记录开仓以来极值 $P_{\text{peak}}$ / $P_{\text{trough}}$ 并持久化至 `strategy_runtime_state`；
     - 当动态追踪止损线优于当前交易所 `STOP_MARKET` 触发价且变动幅度超过防抖阈值（如 `≥ 0.3%` 或 `≥ 0.2 * ATR`）时，同步上移/下移交易所 `STOP_MARKET` 兜底价；当 `@markPrice` 击穿移动止盈线时本地立即市价平仓并撤销兜底单。

---

## 6. SQLite 持久化设计与老数据平滑迁移

### 6.1 真实表结构演进（对齐 `src/db/mod.rs`）

以下严格基于 [src/db/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/db/mod.rs#L550-L583) 中的真实表结构设计增量迁移方案（继续保留 WAL 模式与 `synchronous = FULL`）：

| 现有真实表 / 内存结构 | 变更方式 | 关键字段与迁移说明 |
| :--- | :--- | :--- |
| `app_config` | JSON 结构版本升级 | `config_json` 从 `pairs: Vec<TradingPairConfig>` 升级为 `strategies: Vec<StrategyInstanceConfig>`；写入版本号防回滚冲突 |
| `pair_runtime` | 主键演进为 `(strategy_id, mode)` | 重建或新增 `strategy_id` 列，保存各策略实例的 `RUNNING / PAUSED / STOPPED / ERROR` 状态 |
| `pair_execution_guard` | 主键演进为 `(strategy_id, mode)` | 按策略实例独立记录执行防重入 `dirty` 守护标记 |
| `paper_accounts` | 主键从 `symbol` 演进为 `strategy_id` | 保存每个策略实例独立的虚拟持仓与子账本增量，并在内存 `PaperLedger` 汇总为按计价资产共享的模拟保证金池（见 6.3） |
| `trades` | 新增列并保留索引 | 新增 `strategy_id TEXT`、`strategy_type TEXT`、`position_side TEXT`；历史成交按规则回填 |
| `managed_orders` | 扩展归属列 | 新增 `strategy_id TEXT`、`position_side TEXT` 并建联合索引 `(strategy_id, symbol)`，隔离同币对双策略活跃挂单 |
| `order_identity_observations` / `initial_order_responses` / `terminal_order_disagreements` | 扩展归属维度 | 主键/索引补充 `strategy_id`（或 `position_side`），保证同币对多策略订单证据完全隔离 |
| `pair_intents` / `remainder_plans` / `execution_frontiers` / `cleared_pair_openings` | **保持网格专属**，主键由 `symbol` 扩为 `strategy_id` | 仅限网格策略读写，不混入马丁/CTA 状态；保证同币对双网格（`LONG` + `SHORT`）互相隔离 |
| `scoped_grid_stats` | 主键扩为 `(strategy_id, mode)` | 重命名为或扩展为按 `strategy_id` 存储策略统计 |
| `account_hourly_snapshots` / `daily_snapshots` | JSON 载荷扩展 | 保留按 `(account_scope, mode)` 聚合；[daily.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/snapshots/daily.rs) 中 `DailyPositionItem` 与 `DailyTradeGroup` 新增带 `#[serde(default)]` 的 `strategy_id`、`strategy_type`、`position_side`（并支持 `Both` 方向），保证历史快照 JSON 无损反序列化且同币对双策略成交统计不再混叠 |
| `RevisionTracker`（内存） | 分桶键改为 `strategy_id` | 将 [db/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/db/mod.rs#L229-L255) 的 `by_symbol` 替换为 `by_strategy_id`，防止同币对多策略缓存版本互冲 |
| `strategy_runtime_state`（**新增表**） | 新增持久化表 | 主键 `(strategy_id, mode)`，列 `strategy_type TEXT, state_json TEXT, updated_at TEXT`，存储：<br>• **马丁**：`round_id`、首单价 $P_0$、已成交安全单序号、止损单 ID、追踪止盈极值<br>• **CTA**：开仓均价、开仓 ATR、移动止盈极值 $P_{\text{peak}}/P_{\text{trough}}$、`last_processed_kline_close_ms`、冷却计数 |

### 6.2 现有用户数据自动迁移规则

升级启动时在单一 SQLite 事务内执行幂等迁移：

1. 读取旧 `app_config` 中的 `pairs`（或单交易对 `exchange.symbol` + `grid`）：
   - 按原 `grid.direction` 映射 `position_side`：`Long -> "LONG"`，`Short -> "SHORT"`；
   - 生成确定性无冒号 `strategy_id`：`grid_{symbol_lower}_{direction_lower}`（例如 `grid_solusdc_long`）；
   - 将旧 `GridConfig` 装入 `StrategyConfig::Grid(...)`。
2. 为上述所有现存表的历史行按 `(symbol, mode)` 幂等回填迁移后的 `strategy_id`、`strategy_type = 'grid'` 与 `position_side`。
3. 迁移后的实盘策略在首次启动完成 `dualSidePosition == true` 校验前禁止向交易所发出新订单；若检测到未切换双向持仓，安全置为 `PAUSED` 并推送告警。

### 6.3 模拟盘（Paper）多策略资金池语义

对齐现有 [src/db/paper.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/db/paper.rs) 的 `PaperLedger` 模型：

- **独立持仓与子账本**：`paper_accounts` 按 `strategy_id` 保存每个策略自己的虚拟持仓（`PositionInfo`）与已实现盈亏增量（`Contribution`）。同一 `symbol` 下的做多网格和做空马丁各自统计盈亏，互不覆盖。
- **共享计价资产保证金池**：内存 `PaperLedger` 继续按计价资产（如 `USDC`、`USDT`）汇总同一资产下所有运行中模拟盘策略的钱包余额、未实现盈亏与占用保证金，从而使模拟盘下的 `min_available_margin_pct` 与总览账户权益与币安真实全仓账户语义完全一致。

---

## 7. 回测引擎、API 路由、通知与前端控制台设计

### 7.1 回测引擎与参数扫描（`src/strategy/backtest/`）

参考现有 [src/strategy/backtest/mod.rs](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/src/strategy/backtest/mod.rs) 的 K 线路径模拟与曲线降采样机制，构建多策略统一回测引擎：

1. **统一输入、费率与滑点模型**：
   - 共用币安历史 K 线抓取（`/fapi/v1/klines`）与 CSV 导入能力；
   - 手续费模型升级为显式区分：
     - **`maker_fee_rate`**：用于网格挂单、马丁 Post-Only 安全单、马丁固定限价止盈单；
     - **`taker_fee_rate`**：用于 CTA 市价开平仓、马丁市价首单、追踪止盈与 `STOP_MARKET` 硬止损；
   - 新增可配置 **`slippage_bps`**（如市价单默认 `2–5 bps`，Maker 挂单固定 `0`），真实反映突破市价单与市价止损的冲击成本；
   - 保留 8 小时周期资金费率（`funding_rate_8h`）计算，双向持仓按多空方向分别计提或收取。
2. **新策略回测规则**：
   - **马丁格尔回测**：每根 K 线内部 4 点路径（`open -> low -> high -> close` / `open -> high -> low -> close`）依次检查预挂安全单、均价止盈单、追踪止盈激活/回撤与 `STOP_MARKET` 止损；若开启 RSI 过滤，在 K 线收盘评估。
   - **CTA 趋势回测**：指标与信号严格在 K 线收盘（`close`）评估（杜绝未来函数），开平仓按收盘价叠加 `slippage_bps` 与 `taker_fee_rate` 成交；K 线内部 4 点路径持续检查 `STOP_MARKET` 硬止损与移动止盈触发。
   - **统一扩展报告指标**：在现有 `BacktestReport` 基础上补充：`win_rate`（胜率）、`profit_factor`（盈亏比）、`rounds_or_trades`（完成轮次/开平回合数）、`stop_loss_hits`（触发止损次数）、`total_maker_fees` 与 `total_taker_fees`，并附带同期 **Buy & Hold（买入持有）基准收益率与最大回撤** 对比指标，直观衡量策略超额表现与回撤控制。
3. **参数扫描（Sweep）维度**（复用 `MAX_SWEEP_COMBINATIONS = 200` 上限）：
   - **马丁格尔 Sweep**：`price_deviation_pct` × `step_scale` × `volume_scale` × `take_profit_pct`（或 `max_safety_orders`）。
   - **CTA 趋势 Sweep**：唐奇安 `entry_period` × `exit_period` × `stop_atr_mult`；双 EMA `fast_period` × `slow_period` × `stop_atr_mult`；Supertrend `atr_period` × `multiplier`。

### 7.2 HTTP / WebSocket 接口演进（`src/server/routes/`）

- 策略实例级路由从 `/api/pairs/:symbol/...` 演进为 `/api/strategies/:id/...`：
  - `GET /api/strategies`、`POST /api/strategies`（新增策略，执行 `PositionLegScope` 冲突检查）
  - `GET/POST /api/strategies/:id/config`、`DELETE /api/strategies/:id`
  - `POST /api/strategies/:id/control`（启动 / 暂停 / 撤普通挂单 / 网格重建与反手 / 马丁手动市价结清本轮 `close_round` / CTA 手动市价平仓 `close_position`；所有高影响控制动作均沿用 `expected_mode` 等乐观并发防误操作校验）
  - `GET /api/strategies/:id/orders|trades|logs|status` 与 `/api/strategies/:id/ws`
  - `POST /api/backtest` 支持 `strategy_type` 与对应的单次回测或参数扫描请求。
- 全局批量控制与总览路由（`/api/overview`、`/api/accounts`、`/api/overview/ws`）按 `strategy_id` 聚合返回，附带 `strategy_type`、`position_side` 与 `name`。

### 7.3 双通道通知同步（`src/telegram/` & `src/ntfy/`）

严格遵守 `AGENTS.md` 规范——**Telegram 与 ntfy 必须保持字段、触发时机与文案同步**，保留各自格式：

| 触发事件 | 通知内容要点 | 优先级（ntfy） |
| :--- | :--- | :--- |
| **策略成交通知** | 增加 `[策略类型]` 与 `[仓位腿 LONG/SHORT]` 标签（如 `[马丁格尔 · 做多]`、`[CTA趋势 · 双向]`），含本单角色（首单/安全单 #2/止盈/止损） | 默认（3） |
| **马丁轮次完结（止盈/硬止损）** | 轮次编号、成交安全单数、本轮净盈亏（含手续费）、总耗时、是否自动进入下一轮 | 止盈默认（3）；硬止损高（4） |
| **CTA 趋势开平仓 / 止损触发** | 模板名称（唐奇安/EMA/Supertrend）、信号方向、开/平仓价、ATR 止损位、本笔回合净盈亏 | 平仓默认（3）；止损高（4） |
| **账户未开启双向持仓告警** | 明确提示检测到单向持仓模式、已暂停的实盘策略列表，以及操作指引 | 高（4） |
| **每日快照（Daily Snapshot）** | 汇总行与明细行新增策略类型标签，区分网格、马丁、趋势各自今日盈亏与持仓敞口 | 默认（3） |

### 7.4 Web 控制台交互与视觉设计（遵循 `DESIGN.md`）

严格遵循 `DESIGN.md` 的 **“市场天气预报”** 设计体系与分级信号语法（不单靠颜色传达状态）：

1. **概览页与侧栏（[Overview.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/pages/Overview.tsx)、[StrategyCard.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/components/StrategyCard.tsx)）**：
   - 侧栏与概览卡片支持同 `symbol` 下多个策略并存，标题旁展示「策略类型徽章（网格 / 马丁 / 趋势）」+「方向腿图标与文字（做多 ↑ / 做空 ↓ / 双向 ⇅）」。
   - 概览顶部信号带新增策略类型筛选；卡片四格核心指标按策略类型动态切换摘要：
     - **网格**：买/卖挂单数、网格间距、已完成配对周期；
     - **马丁**：当前轮次进度（如 `安全单 2/6`）、当前持仓均价、距止盈价 / 硬止损价百分比；
     - **趋势**：当前信号与持仓态（持多 / 持空 / 空仓观望）、模板与周期（如 `Supertrend · 1h`）、当前有效止损保护价。
2. **策略详情页（[PairDetail.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/pages/PairDetail.tsx)）**：
   - **网格**：保留原有阶梯深度视图；
   - **马丁**：展示本轮安全单阶梯进度条 + 均价/止盈/止损参考线 + 挂单表；
   - **CTA**：展示实时指标读数（EMA/Donchian/Supertrend/ATR）+ 移动止损/止盈水位线 + 历史回合记录。
3. **策略配置页与专属预览（[PairConfig.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/pages/PairConfig.tsx)、[GridPreview.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/components/GridPreview.tsx)）**：
   - 新建策略时先选策略类型；选择合约后自动校验可用仓位腿（若 `LONG` 已被占用，明确禁用并提示占用方策略名称）。
   - 右侧预览区按策略动态切换：网格阶梯 / 马丁 `0..N` 档明细与满仓风险表 / CTA 基于实时 K 线 ATR 的单笔止损距离与风险敞口预览；马丁与 CTA 预览区同时结合合约当前真实杠杆计算**满仓/单笔所需初始保证金**并与账户可用余额比对，不足时按 `DESIGN.md` 展示黄色分级风险提示。
   - 表单内明确标注参数生效范围（马丁格尔区分「立即生效」与「下一轮生效」；CTA 持仓中锁定模板与 K 线周期）。实盘保存配置强制经过「旧值 → 新值」差异确认，高风险参数保留黄色信号高亮。
4. **回测页（[Backtest.tsx](file:///Users/wangjinqiang/ZCodeProject/BinanceBot/frontend/src/pages/Backtest.tsx)）**：
   - 顶部增加策略类型切换器（网格 / 马丁格尔 / 趋势跟踪），支持 `slippage_bps` 与 Maker/Taker 费率设置、权益/回撤曲线及参数扫描结果一键应用。

---

## 8. 五阶段实施路线图与验收标准

为控制每次变更的复杂度与回归风险，整个计划拆分为五个独立可验收的阶段推进：

### 阶段 1A：多策略 ID、配置模型与 SQLite 骨架迁移（保持单向协议不变）
- **主要交付**：
  1. 引入 `strategy_id`（新建随机短 ID / 迁移无冒号格式）、`StrategyInstanceConfig` 与 `StrategyConfig`（首期仅启用 `Grid` 变体，先验证多态外壳）；**阶段 1A 仍维持「同 `symbol` 最多 1 个策略」的既有冲突校验**，确保与单向持仓协议完全兼容。
  2. 完成第 6 节全部真实 SQLite 表结构升级、内存 `RevisionTracker` 按 `strategy_id` 改造、`DailySnapshot` 向后兼容扩展，以及老网格数据库无损幂等迁移。
  3. 路由升级至 `/api/strategies/:id/...`，前端页面、侧栏、详情与设置页完成 `strategy_id` 驱动与类型/方向徽章基础适配。
- **验收标准**：
  - 既有单向交易语义零变化，全仓测试、Clippy、Fmt 与前端构建全绿：`cargo test --locked`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo fmt --check`、`cd frontend && npm run lint && npm test && npm run build`。
  - 专门集成测试验证：拿一份旧版真实 schema 的 SQLite 数据启动，升级后 `app_config`、历史 `trades`、`scoped_grid_stats`、`account_hourly_snapshots`、`daily_snapshots` 与 `paper_accounts` 数据 100% 保留。

### 阶段 1B：币安双向持仓协议升级与共享执行底座下沉
- **主要交付**：
  1. 全量切换至币安双向持仓模式：`endpoints.rs` 显式传 `positionSide` 并移除 `reduceOnly`、`BinanceOrderResponse` 增加 `position_side`、`PositionCache` 与 `UserDataHub` 按 `(symbol, position_side)` 拆分与分发、`dualSidePosition == true` 启动/周期强校验与安全暂停告警。
  2. 正式放开并实现 `PositionLegScope` 冲突校验（允许同 `symbol` 并行 `1 个 LONG + 1 个 SHORT`，`Both` 独占双腿）、同 `symbol` 双策略挂单/对账严格隔离、`Both` 异常双腿保护、网格一键反手（`reverse_trade.rs`）双向适配、`GlobalPositionLimit` Gross 敞口口径，以及 `PaperLedger` 按 `strategy_id` 独立记账 + 资产池汇总。
  3. 从 `src/strategy/grid/` 下沉通用组件至 `src/strategy/core/`（`ExecutionContext`、`OrderEvidenceBook`、`fill_reconciler`、`PaperBroker`、`RiskGuardEvaluator`），网格私有状态（`pair_intents`、`remainder_plans`、`window_prune`）保留在网格模块内。
- **验收标准**：
  - 模拟交易所集成测试覆盖：单向账户拦截并触发双通道告警、同 `symbol` 并行 `LONG` + `SHORT` 双网格互不误撤对方挂单、网格一键反手遇对侧被占时准确拦截、重启对账精确校验 `positionSide`、`GlobalPositionLimit` 按双腿绝对值之和正确阻断。
  - 全仓 Rust + 前端测试与检查全部通过。

### 阶段 2：条件单（`STOP_MARKET`）与实时 K 线/指标底座
- **主要交付**：
  1. 核实现行币安 USDⓈ-M 条件单接口与 WS 事件规范，实现 `STOP_MARKET`（优先 `closePosition=true` + `MARK_PRICE`）下/查/撤、`OrderEvidenceBook` 对账集成、`-2021` 立即转 `MARKET` 平仓降级，以及模拟盘等价触发撮合。
  2. `MarketStreamHub` 支持 `@kline_<interval>` 动态分批 `SUBSCRIBE`/`UNSUBSCRIBE`、按 `(symbol, interval)` 去重共享缓冲与限并发 REST 预热及断线缺口补齐。
  3. 新建 `src/strategy/indicators/`，全 `Decimal` 实现 `EMA`、`RMA/ATR`、`Donchian`、`Supertrend`、`RSI`。
- **验收标准**：
  - 所有指标具备与参考标准数据逐 Bar 一致的单元测试（无 `f64` 交易计算）。
  - 模拟交易所单测覆盖：`STOP_MARKET` 下单与重启对账、止损价替换流程、`-2021` 拒单立即触发本地市价止损兜底。
  - WS `@kline` 断线重连能自动补齐缺失 K 线且不重复触发同一根收盘 Bar。

### 阶段 3：合约马丁格尔（Futures Martingale / DCA）全栈落地
- **主要交付**：
  1. 后端 `MartingaleEngine`（实盘 + 模拟盘）：状态机、可选 RSI 首单过滤、滑窗 Post-Only 安全单、固定均价止盈单 / 本地追踪止盈、`STOP_MARKET` 轮次硬止损与 `strategy_runtime_state` 持久化；严格实施 `trailing_tp_callback_pct < take_profit_pct`、`stop_loss_pct > D_N`、`D_N < 95%` 校验。
  2. 回测引擎与参数扫描适配马丁格尔（支持 Maker/Taker 费率区分与 `slippage_bps`，CLI + Web API）。
  3. 前端配置页实时 `0..N` 档安全单阶梯预览、详情页轮次进度视图、回测页马丁表单。
  4. Telegram 与 ntfy 同步接入马丁成交、轮次止盈/硬止损通知及每日快照汇总。
- **验收标准**：
  - 模拟盘与模拟交易所覆盖完整链路：首单成交 → 多档安全单连续插针成交并重算均价更新止盈 → 追踪止盈平仓进入下一轮；以及触及 `STOP_MARKET` 后自动暂停。
  - 全仓 Rust + 前端测试、Lint 与生产构建通过。

### 阶段 4：趋势跟踪（CTA）全栈落地
- **主要交付**：
  1. 后端 `TrendEngine`（实盘 + 模拟盘）：K 线收盘信号评估、唐奇安/双 EMA/Supertrend 三套模板（含 `stop_mode` 明确选项）、`FixedNotional` 与 `FixedRiskAtr` 两种定仓、暂停恢复防追旧信号与 `last_processed_kline_close_ms` 防重入、双向先平后开反手、`STOP_MARKET` 硬止损 + 本地移动止盈与防抖更新。
  2. 回测引擎与参数扫描适配 CTA（CLI + Web API）。
  3. 前端配置页（模板切换与实时 ATR 止损距离预览）、详情页实时指标/止损线展示、回测页 CTA 表单。
  4. Telegram 与 ntfy 同步接入 CTA 开平仓、止损触发通知及每日快照汇总。
- **验收标准**：
  - 模拟盘与模拟交易所覆盖完整链路：K 线收盘突破开仓 → `STOP_MARKET` 挂出 → 追踪止盈线随行情上移 → 击穿止盈平仓；`Both` 反手严格先平旧腿确认归零再开新腿；手动暂停恢复不追暂停期内历史信号。
  - 全仓 Rust 测试、Clippy、Fmt 与前端 Lint/Test/Build 全部通过。
