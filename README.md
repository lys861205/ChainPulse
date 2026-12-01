# ChainPulse

**ChainPulse** 是一个基于 Go (`go-ethereum`) 构建的**高性能以太坊 JSON-RPC 客户端封装**与**可插拔存储的 EVM 链上事件索引服务**，内置多节点容错、Reorg 自动检测回滚、工厂合约动态追踪、衍生业务表计算以及 HTTP 查询与监控接口。

---

## 核心特性

### 1. 统一以太坊 RPC 客户端（`ethrpc`）
将 `go-ethereum` 的 `rpc.Client`、`ethclient.Client` 与 `gethclient.Client` 整合为单一入口 [`ethrpc.Client`](ethrpc/client.go)：
* 支持 HTTP / WebSocket / IPC / InProc 连接，支持原始 `Call` 与批量 `BatchCall`。
* 覆盖标准 `eth` 命名空间（链与区块、账户状态与批量 Storage、交易查询与发送、EVM `CallContract`/`EstimateGas`/`SimulateV1`、Filter 与实时订阅）。
* 覆盖扩展命名空间：`web3`、`net`、`txpool`、`debug`（Trace）、`admin` 与 `miner`。

### 2. 高可用事件索引引擎（`indexer`）
* **弹性 RPC 连接池（`RPCPool`）**：支持多节点故障切换（Failover）、令牌桶限流、单次调用超时、指数退避重试，以及 `eth_getLogs` 区块范围/结果超限时的二分自适应拆分（`FilterLogsAdaptive`）。
* **混合同步模式**：定时轮询驱动主流程 + WebSocket（`newHeads` / `logs`）订阅加速触发与断线自动重连，兼顾实时性与数据完整性。
* **Reorg 检测与自动恢复**：通过校验 `ParentHash` 连续性与 `Removed=true` 日志检测链重组，自动回溯共同祖先区块，在事务内擦除分叉数据并重放衍生状态。
* **ABI 解码与工厂合约追踪**：支持多 ABI 注册与通用字段提取；通过 `FactorySpec` 从工厂事件自动发现新部署的子合约、持久化监听并回补当批日志；异常日志隔离写入 `decode_errors`，不阻塞流水线。
* **可观测性与告警**：内置 `Metrics` 统计链头高度、Lag 滞后区块数（支持阈值告警回调）、RPC 错误率与延迟、Reorg 次数及 DB 写入耗时。

### 3. 抽象存储层（`Storage`）
通过 [`Storage`](indexer/storage.go) 接口与驱动注册表（`RegisterStorage` / `OpenStorage`），不同实例可按需选择不同存储后端：

| 驱动名 (`STORAGE_TYPE`) | 实现 | 适用场景 |
| :--- | :--- | :--- |
| `sqlite`（默认） | `Store`（WAL 模式，免 CGo） | 本地开发、单机轻量部署 |
| `postgres` / `postgresql` | `PostgresStore`（原生 `NUMERIC(78,0)` + `JSONB`） | 生产级高并发点查、多实例主备 |
| `kafka` | `KafkaStore`（`event` / `reorg` 事件流 + 底层状态库） | 微服务异步解耦、接入 ClickHouse / ES |
| `memory` | `MemoryStore`（线程安全内存实现） | 单元测试、Dry-Run、临时实例 |

---

## 目录结构

```text
.
├── ethrpc/                  # 统一以太坊 JSON-RPC 客户端封装
├── indexer/
│   ├── api.go               # HTTP 查询、健康检查与指标接口
│   ├── decoder.go           # ABI 解码与工厂子合约动态发现
│   ├── kafka_store.go       # Kafka 事件流存储后端与 REST Proxy Producer
│   ├── memory_store.go      # 内存存储后端
│   ├── metrics.go           # 运行指标与 Lag 告警
│   ├── pipeline.go          # 轮询/WS 混合采集流水线与 Reorg 处理
│   ├── postgres_store.go    # PostgreSQL 存储后端
│   ├── rpc_pool.go          # 多节点限流、重试、Failover 与自适应日志查询
│   ├── storage.go           # Storage 抽象接口与驱动注册中心
│   ├── store.go             # SQLite WAL 存储后端
│   └── types.go             # 配置与核心数据结构定义
└── main.go                  # 索引器与 HTTP 查询服务入口
```

---

## 快速开始

### 1. 编译

```bash
go build -o main .
```

### 2. 环境变量配置

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `RPC` / `RPC_URLS` | *必填* | 节点 RPC 地址（多个节点用逗号分隔，支持 HTTP/WS） |
| `STORAGE_TYPE` | `sqlite` | 存储后端：`sqlite`、`postgresql`、`kafka`、`memory` |
| `STORAGE_DSN` | `indexer.db` | 存储连接串（未设置时回退读取 `DB_PATH`） |
| `HTTP_ADDR` | `:8080` | HTTP 查询服务监听地址 |
| `START_BLOCK` | `0` | 首次启动时的起始同步区块号 |
| `CONFIRMATIONS` | `6` | 安全确认区块数（达到后更新余额等衍生表） |
| `CONTRACTS` | 空 | 监听的合约地址列表（逗号分隔；留空且无工厂配置时监听全部地址） |

### 3. 不同存储后端启动示例

**SQLite（默认，本地开箱即用）：**
```bash
export RPC=http://127.0.0.1:8545
export STORAGE_TYPE=sqlite
export STORAGE_DSN=./indexer.db
./main
```

**PostgreSQL：**
```bash
export RPC=http://127.0.0.1:8545
export STORAGE_TYPE=postgresql
export STORAGE_DSN="postgres://user:password@127.0.0.1:5432/chainpulse?sslmode=disable"
./main
```

**Kafka（REST Proxy / Redpanda Pandaproxy + 本地状态库）：**
```bash
export RPC=http://127.0.0.1:8545
export STORAGE_TYPE=kafka
export STORAGE_DSN="endpoint=http://127.0.0.1:8082&topic=chain.events&state=sqlite&state_dsn=kafka_state.db"
./main
```

**纯内存模式：**
```bash
export RPC=http://127.0.0.1:8545
export STORAGE_TYPE=memory
./main
```

---

## HTTP API 接口

默认监听 `:8080`（可通过 `HTTP_ADDR` 修改）：

* `GET /api/v1/events`：分页查询已索引事件，支持 `address`、`contract`、`event`、`tx_hash`、`from_block`、`to_block`、`from_time`、`to_time`、`confirmed_only`、`sort=asc|desc`、`page`、`page_size`。
* `GET /api/v1/balances`：查询衍生账户余额，支持 `account`、`token` 过滤。
* `GET /api/v1/withdrawals`：分页查询提现记录及状态（`pending` / `confirmed`），支持 `account`、`status`、`page`、`page_size`。
* `GET /api/v1/volumes/daily`：查询每日交易量统计，支持 `token`、`from_day`、`to_day`。
* `GET /api/v1/status`：返回当前 Checkpoint 与指标快照。
* `GET /healthz`：健康检查（2 分钟内无成功同步返回 `503`）。
* `GET /metrics`：返回 JSON 格式的运行指标快照。

---

## 运行测试

```bash
go test -v ./indexer -run 'TestStorage|TestPostgres|TestKafka'
```
