# 对账与安全修复

实现位置：

- `internal/service/reconciliation`：账户级对账、自动修复白名单、启动/周期/异常触发 Runner；
- `internal/adapter/polymarket/trading_client.go`：CLOB Open Orders、Trades 和单订单 Fill；
- `internal/adapter/polymarketdata/positions.go`：Data API 钱包持仓快照；
- `internal/adapter/evmrpc/erc20_balance.go`：ERC20 `balanceOf` 链上余额；
- `internal/adapter/postgres/reconciliation_recorder.go`：run/issue 审计和跨进程单账户互斥；
- `migrations/0006_reconciliation.sql`：对账表与仓位结算生命周期。

## 运行顺序

一次对账以 `execution_account_id` 为隔离边界，钱包只来自 Go 的 execution account 配置，不能由
Python 指定：

```text
读取 PostgreSQL account + 本系统 orders
  -> CLOB Open Orders / Trades（查询失败 != 空集合）
  -> 对每张本地 venue order 拉真实 /data/trades
  -> CONFIRMED Fill 通过 FillLedger 幂等补账
     （receipt 确认数不足 POLYGON_ORDER_FILLED_CONFIRMATIONS 时记为 MINED finality-pending 观察）
  -> 通过原订单状态机 Refresh（不直接 UPDATE orders）
  -> 读取 finality-pending Fill 视图（链上已生效、本地尚未入账的精确增量）
  -> 重新读取本地 positions
  -> 对比 Data API/未来链上 position source（本地 + finality-pending 增量）
  -> 对比 PostgreSQL total_balance/链上 ERC20 balance（本地 + finality-pending 净现金）
  -> 记录 reconciliation_run + issues
```

必须先补真实 Fill、再比较仓位和余额。否则“本地漏了一笔正常 BUY Fill”会被误报成 Phantom
Position，并诱发错误的人工补账。

### 配对成交与已下架订单的回填

单订单 `/data/trades` 查询保留执行钱包 `maker_address` 与市场 `market` 范围，不能用该订单的
token 作为顶层 `asset_id` 过滤：YES/NO 配对成交的顶层 token 属于 taker，maker 分量可能属于
另一 outcome。回填必须按精确 order hash 匹配 `maker_orders`，分别检查钱包、condition、token、
side，再用该分量的数量和价格核验 finalized Polygon OrderFilled 回执；不能将顶层 taker 的
数量、价格或另一账户的 maker 分量入账。同一 trade ID 在不同订单上的分量分别幂等记账。

订单查询 HTTP 200/null 是缺失证据，返回可重试 `CLOB_ORDER_NOT_FOUND`，不是成功的零成交
观察，更不是已经撤单。对账仍先通过独立成交回填路径找回真实 Fill，保留未确认部分的预占。

旧余额异常只有在后续完整对账通过、当前余额匹配、并且已入账成交现金事件的净变化完整解释
原差额时才能自动关闭。仓位减少交给精确 SELL 证据分支；通用 fill-lag 分支不得绕过其来源、
订单身份和完整数量差额检查。不能通过删除 OPEN issue 或手改 UNKNOWN 恢复交易。

连续成交可能使旧远端快照变成中间值，例如本地 60、远端 30，三笔已确认 SELL 回填后
流水为 60→45→30→15。后续对账独立核实当前 15 后，允许按完整流水关闭旧差异：每个
非零份额事件必须关联同账户、market、condition、token、方向和订单的 finalized Fill，
前后数量连续、经过旧远端 30，且最终净变化精确解释当前仓位。缺失流水、非成交调整、
证据不完整、本轮仍有同 token 问题或扫描开始后仍在入账时保留限制；此过程不改写成交或账本。

主动取消或整轮超时会将任务记为FAILED，并保留已有问题；取消后的未执行读取不能被记成
新的账户级数据源故障。父任务仍正常时的依赖超时、独立数据库错误继续按原规则记录。
所有触发类型（含ASSET_DRIFT）都使用 `RECONCILIATION_TRADE_LOOKBACK` 回看窗口，有接管基线的账户取两者较晚者；
非终态订单和受保护的终态订单不受时间窗口限制，始终被选中。ASSET_DRIFT 不再扫描全部历史。

CLOB 已报告 `CONFIRMED`、Polygon receipt 也已稳定但确认数还没到阈值的成交，是预期中的传播
状态，不是数据源故障。它会带着完整 OrderFilled 证据以 `MINED` 状态写入 `execution_fills`
（`applied_at IS NULL`），订单进入 `UNKNOWN + VENUE_FILL_EVIDENCE_PENDING`，预占保持冻结；
链上此时已经减少仓位、增加余额，本地账本仍是成交前的值。对账把每一笔待终局成交的精确
signed shares 和 `net_cash_delta` 加到本地视图后再与链上比较，逐笔归因而不是解释一个总差额：
差额恰好等于待终局成交之和才不记异常，其它差额仍按下文人工核查处理。达到阈值后同一证据
再次读取为 `CONFIRMED`，账本原子入账并释放预占。摘要字段 `finality_pending_fills`、
`positions_explained_by_finality_pending_fills`、`balance_explained_by_finality_pending_fills`
记录这一轮吸收了多少。

## 触发方式

- Go 服务启动时：`STARTUP` 对每个钱包使用常规 `RECONCILIATION_TRADE_LOOKBACK`
  的有界交易窗口，同时无条件选中所有非终态订单、未知订单和仍有活动/不确定预占的终态订单；
  因此启动恢复不会漏掉风险订单，也不会为重放全部历史终态订单和 trades 而阻塞 HTTP；
- Runner 默认每 5 分钟：`SCHEDULED`；
- 下单结果进入 `UNKNOWN`：`ORDER_UNKNOWN`，带 `focus_order_id` 优先处理；
- 撤单结果不确定：`CANCEL_UNKNOWN`；
- 余额或持仓监控发现异常：`ASSET_DRIFT`；
- 运维接口：`POST /internal/jobs/reconciliation/run`。

Runner 的异常队列不阻塞下单线程。即使进程在入队前崩溃，数据库中的 `UNKNOWN`、
`CANCEL_PENDING`、预占和 STARTED attempt 仍会被下次启动扫描发现。PostgreSQL 对每个 account 只
允许一条 `RUNNING` run；启动或周期扫描收到 shutdown context 后，服务会在独立的短时数据库
上下文中把已创建的 run 终结为 `FAILED`，避免留下阻塞下一次启动的账户租约。进程被强制终止等
无法运行清理代码的情形，遗留 run 超过 30 分钟租期后仍会被标记 `FAILED`，防止多实例同时
修复同一钱包。`RUNNING` 或 `FAILED` run 不会让实盘风控判定状态过期：下单时的
`RISK_STATE_STALE` 只看最近一次完成的扫描（`COMPLETED` 或 `ATTENTION_REQUIRED`）的完成时间是否在
`max_state_age_ms` 内；有问题的扫描由 OPEN issue 的 `impact_scope` 决定拦截范围，见下文。

自动订单批次与对账还共享 Runner 的进程内账户执行门。同一钱包正在投递一批 durable intents 时，
`STARTUP/SCHEDULED/ORDER_UNKNOWN/CANCEL_UNKNOWN/ASSET_DRIFT` 和手工触发的对账都会等待批次结束，
避免在部分订单已经匹配、后续订单尚未提交时把正常结算延迟记成账户级漂移并拦截同批后续订单。
互斥范围只覆盖同一 execution account；其它钱包继续独立对账。数据库中的订单幂等、预占、风险闸门
和订单级恢复租约仍是权威安全边界，该进程内执行门不替代任何持久化保护。

手工触发接口经过 Runner（`Runner.RunAccount`），而不是直接调用对账服务：与定时对账、批量下单共用
同一把钱包锁和同一个账户超时（默认 2 分钟，排队时间也计入），结果写入 Runner 的最新结果，下单前的
就绪检查据此判断。手工触发不因决策周期推迟。HTTP 处理函数还把截止时间收紧为
`HTTP_WRITE_TIMEOUT - 10s`（写超时不超过 20 秒时取其一半），保证在连接被关闭前写出响应。两种超时的区别：

- 等锁超时（尚未开始执行）：不写最新结果、保留上一次结果，返回 502 `RECONCILIATION_INCOMPLETE`，
  错误信息注明 “timed out waiting for the execution account lock; reconciliation did not run”。
- 执行中超时：结果记为 `FAILED` 并写入最新结果，与定时对账失败一样使该钱包拒单，直到下一次成功的对账。

只允许 Runner 管理的活动钱包；隔离（quarantined）或未配置的钱包直接报错。响应格式不变：
成功 `200 {"data": Result}`；失败 `502 {"data": Result, "error": {"code": "RECONCILIATION_INCOMPLETE", ...}}`；
参数错误仍为 400。

手工触发示例：

```http
POST /internal/jobs/reconciliation/run
Authorization: Bearer <JOB_TOKEN>
Content-Type: application/json

{
  "execution_account_id": "account-model-a-multfactor-v1",
  "trigger": "ASSET_DRIFT",
  "focus_order_id": "ord-123"
}
```

## 单笔异常订单的隔离

一张 `UNKNOWN/RECONCILING/CANCEL_PENDING/SUBMITTING` 或仍有冻结预占的 `CANCELLED` 订单的恢复失败，不应让同一账户的其它市场
停止交易，也不应把正常的账本比较误判成人工漂移。实现位置：

- `internal/service/orderrecovery`：订单级恢复守卫（租约、单笔超时、退避、升级）；
- `internal/adapter/postgres/order_recovery_lease.go` + `migrations/0027_order_recovery_isolation.sql`：
  `order_recovery_leases` 持久化租约与重试计划；
- `internal/service/reconciliation/recovery.go`：未解决订单视图，隔离资产比较；
- `reconciliation_issues.impact_scope`：每条 OPEN issue 持久化其交易影响范围。

### 订单级租约与版本校验

快速订单扫描（`ordercoordinator`，秒级）与定时对账（分钟级）都会恢复同一张不确定订单。除了已有的
revision compare-and-swap，两者现在先按 `order_id` 获取同一条 `order_recovery_leases` 租约：

- 任一获取任务的租约未过期（每次获取生成独立随机持有令牌，同名进程不能重入） → 本轮跳过该订单（`orders_recovery_deferred`），不重复调用交易所；
- 获取时锁定实际订单并核验 account/revision，再插入或锁定租约行；首次获取竞争、陈旧版本均不能绕过互斥；
- `next_retry_at` 未到 → 跳过；即时 focus 触发也不能绕过，避免异常触发风暴；快速扫描在 SQL 的 LIMIT 之前排除被占用或未到重试时间的订单；
- 工作完成后释放：脱离恢复状态 → 删除租约；仍在等待（成交明细传播中、revision 冲突）→ 不消耗重试
  预算，每次至少等待基础重试间隔；升级人工队列后使用最大退避；数据源失败或单笔超时 → `attempts+1`，`next_retry_at = now + min(30s × 2^(attempts-1), 10m)`。

### 单笔超时、退避与人工队列

每张订单的恢复调用受 `ORDER_RECOVERY_TIMEOUT`（默认 30s）约束；超时按失败记录并以 ERROR 日志告警，
其余订单和其它账户继续扫描。自 `first_pending_at` 起超过 `ORDER_RECOVERY_ESCALATE_AFTER`（默认 30m）
仍未解决的订单记 `ORDER_RECOVERY_STALLED`（`MANUAL_REVIEW`），进入人工队列；自动重试仍以上限退避继续，
但任何路径都不会自动释放该订单可能已成交的预占。

| 环境变量 | 默认 | 含义 |
| --- | --- | --- |
| `ORDER_RECOVERY_TIMEOUT` | 30s | 单笔恢复调用超时 |
| `ORDER_RECOVERY_LEASE_TTL` | 2m | 租约有效期（必须大于超时） |
| `ORDER_RECOVERY_RETRY_BACKOFF` | 30s | 失败后首个退避 |
| `ORDER_RECOVERY_MAX_BACKOFF` | 10m | 退避上限 |
| `ORDER_RECOVERY_ESCALATE_AFTER` | 30m | 进入人工队列的挂起时长 |
| `ORDER_RECOVERY_PENDING_GRACE` | 2m | 成交明细传播期内不记 `ORDER_RECOVERY_PENDING` 的宽限 |

### 未解决订单不污染资产比较

本轮恢复没有完成的订单（被跳过、失败、超时、仍在等待且账本里没有对应 MINED 成交）构成“未解决订单”
视图。它们的预占仍然冻结，因此链上任何由它们造成的变动都有界：

- 持仓：这些订单的 token 本轮不参与持仓比较（`positions_deferred_for_unresolved_orders`），不会记
  `POSITION_DRIFT`；其它 token 照常比较。
- 余额：`外部余额 − (本地余额 + 待终局成交净现金)` 若落在
  `[−Σ BUY 剩余预占金额, +Σ SELL 剩余预占份额 × 1]` 之内，记 `BALANCE_DRIFT + RETRY_LATER`（并把差额归因
  到这些订单），而不是账户级 `MANUAL_REVIEW`；超出区间仍按原逻辑记人工漂移。
- 已经有 `MINED` 成交、只在等待确认深度的订单，由既有的 finality-pending 视图解释，不算未解决。
- 未解决订单记 `ORDER_RECOVERY_PENDING`（`RETRY_LATER`），使后续干净对账不会在订单尚未收敛时自动
  关闭它的 issue；成交明细传播的前 `ORDER_RECOVERY_PENDING_GRACE` 内保持静默但仍排除其 token。

### “对账完成”与“允许交易”分离

run 状态不变：无 OPEN issue 为 `COMPLETED`，有 OPEN issue 为 `ATTENTION_REQUIRED`，无法建立本地权威为
`FAILED`。新增的 `impact_scope` 说明每条 OPEN issue 阻止什么：

| impact_scope | 何时 | 效果 |
| --- | --- | --- |
| `ACCOUNT` | `BALANCE_DRIFT`(MANUAL)、`SOURCE_CONFLICT`、账户级 `SOURCE_UNAVAILABLE`、缺少市场身份的 issue、未知类型 | 该账户所有新下单被拒 |
| `ORDER` / `TOKEN` | 订单级 `SOURCE_UNAVAILABLE`、`SUBMIT_UNCONFIRMED`、`FILL_FINALITY_STALLED`、`ORDER_RECOVERY_*`、`POSITION_DRIFT`、`PHANTOM_POSITION`、baseline drift、`EXTERNAL_TRADE` | 只拒绝同 token / 同 condition / 同 market 的新下单 |
| `NONE` | `OBSERVED_ONLY`、由未解决订单解释的 `BALANCE_DRIFT`(RETRY_LATER) | 不阻止交易 |

三处门控使用同一份范围：Go 侧 `Runner.CheckPlacement(order)`（`placementReadinessVenue`）、
`ReservationManager` 的 live risk 授权、以及 `enforce_live_order_submit_risk` 提交触发器。
`RISK_STATE_STALE` 的新鲜度现在取最近一次 **完成的扫描**（`COMPLETED` 或 `ATTENTION_REQUIRED`），
`RUNNING/FAILED` 仍不计。`Result.Impact` 和 run summary 中的 `impact_account_wide / impact_scoped_orders /
impact_scoped_tokens` 给出影响范围；`/health/ready` 只在账户级问题或扫描过期时报不就绪。

### 按核验范围关闭历史问题

`CompleteWithState` 在同一事务中完成历史问题收敛、读取该账户所有持久化 OPEN issue、计算影响范围并写入 run。
“本轮没有重现”本身不足以关闭历史问题；摘要中的 `verified_source:<source>`、`verified_position:<token>`、
`verified_order:<order>`、`verified_balance:` 必须来自本轮实际成功的检查。缺失字段（包括旧版本的 run）视为未核验。
即使 run 为 `ATTENTION_REQUIRED`，已恢复的数据源、已核实订单或资产也可独立关闭相应历史问题。

仍有 OPEN、可重试的订单级问题（含 `ORDER_RECOVERY_STALLED`）时，该订单独立于普通回溯窗口
进入恢复集；即使已是 FILLED、预占已结清，也必须重新执行订单级成交核验，不能仅凭本地终态
关闭旧问题。恢复集按订单去重，继续遵守同一租约、超时和持久化退避；核验成功并关闭问题后
自动退出此恢复集。历史人工财务问题不因这个入口而被自动放行。
跳过的 token、仅由冻结预占范围解释的现金差额、当前仍重现的异常，以及失败 run 都不能据此关闭问题。
余额/仓位的人工漂移继续要求现有的已确认成交与账本事件归因；不会通过设置核验标记制造成交或改写余额。

每个账户有独立工作线程和最多一项待处理请求；重复触发合并为一次账户扫描。单账户扫描默认超时为
`min(2 × interval, 2m)`，其他账户的扫描和心跳独立推进。该超时必须小于结果新鲜度窗口，且不会启动
脱离 context 的后台恢复。下单门控结果包含历史未解决问题，不会再出现本轮日志显示“仅局部异常”而
数据库仍存在账户级拦截的差异。

撤单终局也共享恢复租约。宽限期以已持久化的撤单观察为起点，不能因每次 GET 的新读取时间重置。
相同错误不再重复追加 CANCELLED→CANCELLED 事件；交易所 404、成交明细不足或累计成交量不符仍保持预占。

### 接管基线增补（baseline amendment）

接管基线（0014）每个账户只封存一份，处置（0016）只能通过带成交编号的外部卖出或采纳来消耗它。
有两种真实情况不属于这两者，会让 token 级 `POSITION_DRIFT` / `EXTERNAL_POSITION_BASELINE_DRIFT` 永远关不掉：

- **ADD_RESIDUAL**：账本接管前钱包里就有、基线没登记的零头。系统之后买入同一 token，链上就等于账本加零头。
- **RETIRE_CONSUMED**：未托管的基线份额已被链上销毁（例如败结算 outcome 的零收款赎回），基线却仍声称持有。

增补记录（迁移 0037，表 `execution_external_position_baseline_amendments`）把这两类事实连同链上证据追加写入，
只改变对账使用的所有权等式 `链上份额 = 未托管基线剩余 + 托管账本份额`，不改基线、持仓、lot、成交和现金：

- 追加写入；`UPDATE` / `DELETE` / `TRUNCATE` 被触发器拒绝。
- 数据库触发器再次校验：证据必须带 `wallet_address`、`block_number`、`chain_shares`；token 身份必须与封存基线项和更早的增补一致；
  `RETIRE_CONSUMED` 必须恰好消耗全部剩余，且证据中钱包已不再持有；`ADD_RESIDUAL` 的证据中钱包必须持有该 token。
- 视图 `execution_external_position_baseline_remaining` 是“未托管剩余”的唯一定义（基线项 − 处置 + 增补）。
  读取模型 `ListExternalPositionBaselines` 与三处赎回安全检查（待赎回同步、提交前检查、入账前检查）都读它，
  因此被登记的零头同样会让该 condition 的自动赎回转 `MANUAL_REVIEW`，不会把未托管份额一并赎掉。
- 基线里没有的 token 以 `BASELINE_AMENDMENT` 来源并入基线集合，集合整体使用同一个 `effective-baseline:<account>` 标识。
- 已有的人工 issue 由 `resolveAmendedBaselineIssues` 自动关闭，条件是：该 token 有增补；本轮独立核验了该 token
  （`verified_position:<token>`），或其未托管基线已被完全退役且 `verified_source:EXTERNAL_POSITIONS`；并且本轮该 token 没有新问题。

比较容差：封存基线仍按精确相等比较；只有 `BASELINE_AMENDMENT` 来源的残余（链上精确值）在与 Data API 比较时，
容许一个 Data API 显示单位（0.001 份）的差，因为 Data API 把份额四舍五入到 3～4 位（例如链上 5.025174 显示为 5.0251）。
对账与运维视图（`liveoperations`）使用同一规则（`domain.BaselineSharesTolerance`）。

Data API 不返回的基线零头：未托管基线（含增补）的 token 不在外部快照里，且“基线剩余 + 托管份额”为正且不超过 0.1 份时，
对账在同一确认区块读取该 token 在 Conditional Tokens 与 PositionManager 的 ERC-1155 余额（`KnownPositionBalances`）。任一读取失败或两边同时持有时，按来源不可用处理。链上与预期精确相等即视为核验通过（`verified_position:<token>`，
摘要计数 `baseline_dust_verified_onchain`），不再按外部为 0 报漂移；不等则记 `EXTERNAL_POSITION_BASELINE_DRIFT`，外部值为链上值、
来源 `EVM_ERC1155_ETH_CALL`；读取失败记 token 级 `SOURCE_UNAVAILABLE + RETRY_LATER`。超过 0.1 份的缺失仍按外部为 0 报漂移，
因为大额缺失更可能是数据源故障。有托管行时身份须与基线一致才走此路径；token 有未决订单时不读链上。基线本身从不修改。

运维命令 `cmd/baselineamend` 只推导、不猜测：从链上读取钱包 ERC-1155 余额（已确认区块），从账本读取托管份额与基线剩余，
身份取自托管持仓（ADD）或封存基线项（RETIRE），`neg_risk` 未知即拒绝。残余默认不得超过 `--max-add-shares 0.1`。

```bash
# 干跑：打印将要写入的增补及其 amendment_id
baselineamend --account main --token <id> --kind add|retire --actor <运维> --reason <原因> [--note <交易哈希>]
# 写入：必须固定同一区块，并回填干跑打印的 id
baselineamend ... --block <N> --apply --confirm-id <amendment_id>
```

需要 `TRADING_EXECUTION_DATABASE_URL`（有 INSERT 权限的角色）、`POLYGON_RPC_URL`、`POLYGON_ORDER_FILLED_CONFIRMATIONS`。
同一增补重复写入是 no-op（`amendment_id` 由账户、token、类型、份额与区块哈希决定）。写错只能追加反向增补，不能改。

## 自动修复白名单

| 事实 | 证据要求 | 自动动作 |
| --- | --- | --- |
| 漏 BUY Fill | `/data/trades` 中属于本地 `venue_order_id` 的 `CONFIRMED` trade component | FillLedger 原子扣现金、增仓位/lot、更新订单和预占、写 outbox |
| 漏 SELL Fill | 同上 | FillLedger 原子加现金、减少目标 lot、计算 PnL、更新订单和预占 |
| 已补 SELL Fill 后遗留旧 `POSITION_DRIFT` | 后续对账独立核验该 token 成功、精确 account/market/condition/token 当前本地值等于旧 remote value，且 issue 后已确认 BUY/SELL fills 的净 shares 精确解释全部差额 | 仅把旧 issue 幂等改为 `RESOLVED + AUTOMATIC`；不创建第二笔 Fill，也不直接改仓位 |
| 本地仍 LIVE、远端已取消 | CLOB 单订单查询明确返回 cancelled，且真实 Fill 已先同步 | 走订单状态机到 `CANCELLED`；保留预占，经过 Fill grace 并再查 Trades 后释放 |
| Market 已结算 | 外部持仓源明确 `redeemable=true`，且多个已配置来源一致 | 仓位/lot 改为 `SETTLED_PENDING_REDEEM`；不清 shares、不提前记 payout |
| 待赎回 condition | settlement price 已冻结为精确 `0/1`、所有 managed lot 的 `neg_risk` 一致、该 condition 无剩余 external baseline、adapter 授权已确认 | 先持久化 `*_SUBMITTING`，再提交精确 `redeemPositions`；只有 canonical `PositionsRedeemed` 回执达到确认深度后，才关闭 lot/position 并增加现金、实现 PnL |
| 赎回已落链、账本未入账 | `polymarket_redemptions` 处于 REDEEM_SUBMITTING/REDEEM_SUBMITTED/CONFIRMED | 已结算仓位从外部快照消失、链上余额恰好多出 payout 不记漂移；OPEN 仓位消失或余额差额不等于 payout 仍记 `MANUAL_REVIEW` |
| 赎回已入账、Data API 尚未索引 | 本地仓位 `CLOSED` 且 shares 为 0，同 condition 的赎回在 30 分钟内 `APPLIED`，远端仍 `redeemable=true` 且数量精确等于该 token 已赎回份额 | 记 `POSITION_DRIFT + RETRY_LATER`，下一次干净对账自动 `RESOLVED`；超出宽限期或数量不符仍是 `MANUAL_REVIEW` |

所有自动修改都复用现有的 PostgreSQL 事务边界和状态机。对账服务本身不能绕过 FillLedger 直接
改余额、仓位数量或成交记录。

二元市场输方的权威 settlement price 是 `0`。`execution_positions.mark_price` 对 OPEN 和
`SETTLED_PENDING_REDEEM` 仓位仍必须为 NULL 或正数；只有赎回事务把仓位原子切换为 `CLOSED` 时才允许
保存 `mark_price=0`。readiness 要求 `execution_positions_mark_price_lifecycle_check` 存在，避免旧的
`mark_price > 0` 约束让输方仓位关闭失败并回滚整个 condition 的 payout 入账。

Auto redeem 不使用“持有 48 小时”条件，也不使用 CLOB SELL。一次 condition 赎回会消耗钱包在该
condition 下的完整 ERC-1155 余额，因此发现任何未消耗 ownership baseline、开放/预占 lot 或不一致的
adapter identity 时都会进入 `MANUAL_REVIEW`。网络提交前先落 durable intent；若提交响应丢失，先用
Data API 找候选交易并用 Polygon 回执验证，有证据就确认、不重发。

**同钱包串行。** Deposit Wallet 的 nonce 只在批次上链执行后才推进，同一钱包有一笔在途时再取 nonce 会
拿到同一个值，第二笔被 relayer 拒绝。因此同一 `execution_account_id` 同一时刻最多一笔
`APPROVAL_SUBMITTING/SUBMITTED`、`REDEEM_SUBMITTING/SUBMITTED`；其它到期行保持 `READY` 等待
（Info 日志 `redemption deferred`，不改库、不计失败），直到前一笔 `CONFIRMED`（约 3 分钟）。检查在
`BeginRedemptionSubmission` 的账户锁与 SERIALIZABLE 事务内完成。`MANUAL_REVIEW` 不占位。

**提交失败分类与自动重试。** 每次提交失败的原始报错追加写入 `polymarket_redemption_submit_failures`
（只追加，触发器拒绝 UPDATE/DELETE/TRUNCATE；含分类、HTTP 状态、完整响应体、尝试开始时间），同时打 ERROR
日志 `Polymarket redemption submit failed`。一个 (账户, condition) 的失败行数达到
`POLYMARKET_AUTO_REDEEM_MAX_SUBMIT_ATTEMPTS`（默认 3，范围 1–10）即转 `MANUAL_REVIEW`，原因里带最近一次原始报错。

| 分类 | 判定 | 处理 |
| --- | --- | --- |
| `NOT_SUBMITTED` | 取 nonce、签名等发出 `POST /submit` 之前就失败 | 立即复位 `READY`，一个 retry interval 后重提 |
| `REJECTED` | `POST /submit` 返回 4xx（408 除外） | 同上 |
| `AMBIGUOUS` | 超时、断连、5xx、408、响应不可解析 | 留在 `*_SUBMITTING`，每轮查 Data API 活动；找到则走回执确认；满 ambiguity timeout 仍无活动则在失败次数内复位 `READY` 重提，否则转人工 |

这放宽了「歧义结果不重发」：只有在满 ambiguity timeout 且链上查不到任何赎回活动之后才重发，重发前账本安全前置条件重新校验，
同钱包串行保证 nonce 正确，并且总次数封顶。提交成功后 relayer 报 `STATE_FAILED/STATE_INVALID` 仍直接转
`MANUAL_REVIEW`（可能是真实的链上回滚）。EOA（RPC 直发）账户的提交失败一律按 `AMBIGUOUS` 处理。

赎回状态机的每个等待都有上界，避免一条记录永远占用对账豁免：

- `CONFIRMED` 入账失败时区分原因。回执 payout 与 `shares × settlement_price` 不精确相等、settled lot 合计不等于
  仓位、baseline 残留等证据类失败重试也不会改变，立即转 `MANUAL_REVIEW`。其他失败（数据库超时、锁冲突、网络、
  可修复的约束错误）一律持续重试，永不因超时转人工：链上结果已经确定，账本只是落后，转人工只会让它永远落后。
  confirmed_at 起 `POLYMARKET_AUTO_REDEEM_AMBIGUITY_TIMEOUT` 内按 retry interval 重试；之后间隔为
  `min(5 分钟, max(retry interval, (now - confirmed_at) / 4))`，每次失败打 ERROR 日志
  （`execution_account_id`、`condition_id`、`transaction_hash`、`failing_for`、`last_error`），
  `polymarket_redemptions.last_error` 保存最近错误。
- 对账同时对 confirmed_at 超过同一 ambiguity timeout 仍未入账的 `CONFIRMED` 赎回记
  `REDEMPTION_APPLY_STALLED`（`OBSERVED_ONLY`、`impact_scope=NONE`、带 `condition_id`）。它不拦单，
  在途豁免照常生效（钱包的钱只会比账本多，已结算仓位本来也不能交易）；该赎回变为 `APPLIED` 且
  当轮未再现时自动关闭。
- `APPROVAL_SUBMITTED` / `REDEEM_SUBMITTED` 在 relayer 持续返回 pending、没有 tx hash、或回执迟迟不最终化时，
  自 submitted_at 起超过 ambiguity timeout 即转 `MANUAL_REVIEW`。
- 进入 `MANUAL_REVIEW`（只可能来自永久证据错误、提交失败次数耗尽，或确认阶段的超时）后该 condition 不再被视为
  in-flight，对账会如实报出仓位缺失与余额多出，由人工处理。

## 必须人工核查

以下 issue 保持 `OPEN + MANUAL_REVIEW`，不会猜测修复：

- `SUBMIT_UNCONFIRMED`：无法证明 POST 是否到达 CLOB，且没有 venue order id；禁止自动重发；
- `POSITION_DRIFT`：补完可证明 Fill 后，数量仍不一致；
- `PHANTOM_POSITION`：钱包有 shares，但本地没有可归因的 order/fill/position；
- `EXTERNAL_TRADE`：成交无法映射到本系统订单，无法区分人工或其他程序交易；
- `BALANCE_DRIFT`：链上余额和本地 total balance 不同，但没有可归因的 Fill/redeem/cash event；
- EVM ERC20 余额快照必须先读取确定的区块号，再对该区块执行 `eth_call`，并把区块号持久化到
  `reconciliation_issues.remote_block_number`。成交延迟导致的 `BALANCE_DRIFT` 只能由该区块及之前的
  已确认 `OrderFilled` 事件解释；不得按观察时间、当前余额或本地入账顺序猜测快照包含了哪些成交。
- 没有 `remote_block_number` 的历史余额告警保持人工处理，不能自动关闭。
- `SOURCE_CONFLICT`：Data API、链上或多个 RPC 相互矛盾；本轮关闭所有相关自动修复；
- `FILL_FINALITY_STALLED`：CLOB 已 `CONFIRMED` 的成交在 `match_time` 之后超过
  `POLYGON_FILL_FINALITY_MAX_AGE`（默认 30m）仍未达到确认阈值。确认数只会因为交易被丢弃、
  被 reorg 重新打包或 RPC head 卡住而停止增长，必须人工核对 receipt 是否 canonical；
- `EXTERNAL_ORDER` 使用 `OBSERVED_ONLY`：只展示，不撤销、不修改、不导入成本系统。

API/RPC 失败记录为 `SOURCE_UNAVAILABLE + RETRY_LATER`。查询接口可以有界重试，但失败结果绝不
转换成 `[]` 或余额 `0`。

Data API `/v2/positions` 使用 `filter_amount=0&include_archived=true` 按 cursor 分页读取（v1 已于 2026-11-02 下线），
避免默认 0.1 份阈值或 archived 过滤把真实小仓位隐藏；即便如此 v2 仍会漏掉部分零头，由上面的链上核对兜底。官方上限是 150 次/10 秒；adapter 在所有钱包间共享一个默认 10 QPS 的
节流器，对账周期不为每个 model/strategy 建立独立 client。

历史 Kalshi `MANUAL_REVIEW + RECONCILIATION_REQUIRED` 只能使用 `cmd/kalshirepair` 做精确订单
修复。工具默认 dry-run，强制指定 `kalshi:<logical-account>` 和本地 order ID；`--apply` 还必须
提供完全相同的 `account/order` 确认串。只有 Kalshi 按 `client_order_id` 找到权威 order ID、
再由单订单详情和该 order ID 的 fills 接口共同证明订单已取消、零成交且已过 finality grace 时，
才在一个 PostgreSQL
事务中更新订单审计、释放预留并关闭该订单的问题。远端证据还必须和本地 intent 的 canonical
`outcome_side/book_side`、LIMIT 类型、YES-book 价格及 subaccount 完全一致。已弃用的
`action/side` 不作为身份依据；当前 GET Orders 不一定
返回 `time_in_force`，因此远端仅在该字段存在时核对 FOK。该手工工具只处理上线 IOC 之前已冻结的
LIMIT/FOK 订单；新的 Kalshi IOC 订单由常规 order coordinator、官方 order/fills 查询和 finality grace 自动收敛，
不进入这个 legacy no-fill repair。
`self_trade_prevention_type` 与 `cancel_order_on_pause` 可能不回显，只保留为观测字段，不参与
terminal cancelled + zero-fill 的身份判断或幂等指纹。
工具禁止广扫，也不会从远端余额推断订单结果。

Kalshi 启动时读到的 `balance` 是交易所当前可用现金，不是可以无条件覆盖本地累计账的总账基线。
只要该账户存在 `ACTIVE/RECONCILIATION_REQUIRED` reservation 或非零本地预留，启动就保留本地
`total/available/reserved` 不变，先由 order/fills 恢复链路应用真实成交，避免“外部余额已经反映成交，本地 fill 又记一次”。
只有本地没有未决交易资产时才更新外部现金基线。

若已存在的 Kalshi 账户在启动时遇到短暂远端 preflight 失败，进程保留 maintenance-only route：
禁止新的策略 intent，但该账户仍在 coordinator 扫描范围内，历史订单可继续 `Refresh/FinalizeCancellation`。
尚未发到交易所的历史订单不会在 maintenance-only 状态下自动提交；每次延后都会写入 `MAINTENANCE`
审计事件并刷新重试时间。取消终局所需的 order/fills 证据暂不可用时也会持久化退避，避免坏订单长期占满恢复批次。
如果本地凭据/配置错误导致连 maintenance route 都无法构建，且账户仍有未决 reservation，服务启动失败关闭，
不会带着失管订单假健康上线。

## 异常处理覆盖

| 异常 | 当前处理 |
| --- | --- |
| token 缺失、size <= 0 | `OrderIntent.Validate` 直接拒绝，不调用 CLOB、不重试 |
| 策略价格过期 | Market validator 下单前读最新 top-of-book，BUY 超过 `worst_price` 返回 `PRICE_DRIFT`；SELL 不做该检查 |
| 无订单簿/无买盘 | BUY 拒绝；SELL 在官方成功返回单边/空盘口时可提交；读取失败仍拒绝，不伪造成交 |
| tick、金额、shares 精度错误 | Polymarket adapter 使用十进制定点换算，下单前校验 tick/精度和 BUY 最小量 |
| 不足最小 SELL shares | 满足精度的策略 SELL 可提交，由交易所决定是否接受；无真实成交则保留原有 shares |
| 余额不足或余额滞后 | PostgreSQL 先原子预占；CLOB 拒绝后重新读链上余额并触发对账，不能用 Redis 锁补救 |
| CLOB 查询不可用 | 只对读请求有界重试；保留原订单和预占，不能解释为“没有订单” |
| `/trades` 延迟 | 保持 `UNKNOWN/RECONCILING` 并使用重叠窗口重查；不从 `size_matched` 伪造 Fill |
| 单笔订单恢复持续失败 | 订单级租约 + 退避重试，超时告警；其它订单继续扫描；超过升级窗口记 `ORDER_RECOVERY_STALLED` 进入人工队列，预占不自动释放 |
| placement status=`delayed` | 只映射为 `ACKNOWLEDGED`，不入仓位 |
| Cancel Race | `CANCEL_PENDING` 后先同步 Fill，再查订单；成交优先按真实 Fill 入账 |
| 部分成交 | 累计 shares/notional/fees，保存未成交预占和剩余 lot，不清零 |
| 人工挂单 | `EXTERNAL_ORDER` 只读展示；只有数据库中本系统拥有的 order 才能撤销 |

## 结算与 Redeem 边界

对账模块能确认“Market 已结算”，但不能把它当作“赎回已成功”。它只写：

```text
execution_positions.lifecycle_status = SETTLED_PENDING_REDEEM
position_lots.status                  = SETTLED_PENDING_REDEEM
shares / cost_basis                   = 原值保留
```

链上提交由 `internal/service/autoredeem` 负责，状态持久化在 `polymarket_redemptions`：广播结果未知时只能按
Data API 活动与 Polygon receipt 恢复，禁止盲目重发；确认成功后再用一个 PostgreSQL 事务关闭 shares、记录
实际 payout 和 realized PnL。没有 receipt 时绝不能靠 Data API 仓位消失来猜赎回成功。

## 待确认 Polygon 凭证与数据库迁移

### 订单数量的实际响应兼容

官方订单文档示例采用6位base units，但实测 `/data/order/{id}` 也会返回
`original_size="48"`、`size_matched="19.01"` 的人类份额表示。仅凭有无小数点区分单位会
把原始数量错读成0.000048，导致部分成交查询失败并跳过IOC撤余量。

适配器保留原始值；只有原始数量恰好等于持久化签名订单份额，且订单、市场、token、方向
全部一致时，才选用人类份额解释。其他情况保持原有base-unit解析，不以数值大小猜单位。
这同时用于状态与成交均价核验，不改变权威成交入账来源。形状不合法的订单响应为可重试
外部证据错误，不应因普通重试次数耗尽而自动推入不可继续恢复的人工终态。

参考：https://docs.polymarket.com/api-reference/trade/get-single-order-by-id

### 浅确认凭证

迁移 `0028_pending_polygon_settlement_evidence.sql` 必须先于依赖它的服务版本上线。
经严格校验但尚未达到配置确认数的 receipt 会保存为 `MINED`，保留完整结算凭证；此阶段
`confirmed_at`、`applied_at` 均为空，不更新现金或仓位，也不释放预占。达到确认深度后，同一
fill identity 升级为 `CONFIRMED` 并只入账一次。不能把待确认数据强改为 CONFIRMED 来绕过约束。

迁移保留原有链、合约、交易、订单、token、方向、金额字段形状和链上日志唯一性约束；
新增具名的待确认不得入账约束。数据库就绪检查要求该约束存在，防止遗漏迁移却报告可用。
PostgreSQL 完整路径测试同时覆盖浅确认不入账、最终确认入账、重复回放、MINED 提前入账拒绝，
以及遗漏新约束时就绪检查失败。

## 生产装配

`cmd/server` 的 live composition 已把以下组件连接到同一个 shutdown context：

```text
Postgres OrderRepository + ReservationManager + FillLedger + ReconciliationRecorder
Polymarket TradingClient（同时实现 Venue/Fill/Reconciliation source）
Polymarket Data API PositionClient
EVM RPC ERC20BalanceClient（token/asset/decimals 必须使用当前实盘 collateral 配置，不能硬编码旧 USDC）
fillprocessor.Service + execution.Service + reconciliation.Service + reconciliation.Runner
```

`execution.Params.Reconciliation` 通过 trigger bridge 指向 Runner，HTTP 的 `Reconciliation` 指向
同步 service。启动 reconciliation 必须全部成功，heartbeat 和后台 loop 才会启动；任何账户结果
不新鲜、loop 停止或 heartbeat 失效都会只阻止新 Place，不阻止 Cancel/Get。

上线前还要为实际 Polygon RPC/Data API 做故障注入：超时、429、分页重复、API 相互矛盾、
`/trades` 延迟、Cancel Race、进程在网络调用后/数据库提交前崩溃。PostgreSQL migration 集成测试
需要通过 `TRADING_EXECUTION_TEST_DATABASE_URL` 在目标版本上运行。

官方对照：

- <https://docs.polymarket.com/api-reference/core/get-current-positions-for-a-user>
- <https://docs.polymarket.com/api-reference/trade/get-trades>
- <https://docs.polymarket.com/api-reference/rate-limits>
- <https://docs.polymarket.com/resources/contracts>

## 定时对账与决策周期错峰

钱包锁（`AcquireExecutionAccount`）让同一钱包的下单批次与对账互斥，但它先到先得、没有优先级：对账先拿到锁时，下单批次要等整轮对账结束，信号可能因此超过 `max_signal_age` 被拒（`SIGNAL_STALE`）。因此：

- 已完结订单跳过逐单成交同步：`FILLED` 订单若账户级成交扫描成功、该订单在交易所的每个成交分量都是 `CONFIRMED`、且本地都有 `CONFIRMED` 并已入账的同名成交（`execution_fills`），本轮不再逐单读取成交（摘要计数 `orders_sync_skipped_settled`）。任何一条不满足、读取本地成交失败、关注订单、有未决问题的订单，以及 `CANCELLED`/`MANUAL_REVIEW`/未完结订单，都照旧同步。钱包 6 过去每轮重复同步约 270 个这类订单（约 0.59 秒/单，单轮 160–230 秒）。
- `RECONCILIATION_SCHEDULE_OFFSET` 把定时对账固定在墙上时钟 `offset (mod RECONCILIATION_INTERVAL)` 的时刻，不再随服务重启漂移。生产配置 `3m30s`：对账在每 10 分钟周期的 x3:30 与 x8:30 开始，决策在 x0:15 开始。未配置时保持启动后按间隔触发。
- `SCHEDULED` 对账在拿锁前检查决策周期：正在运行，或 60 秒内将开始时推迟（每 2 秒复查，不持锁），最多推迟 3 分钟，超过后照常运行并打 WARN。启动对账、订单/撤单未知、资产漂移与手工触发不推迟。
