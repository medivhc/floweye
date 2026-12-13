# floweye 总体设计

- 文档：`docs/DESIGN.md`
- 工作项：W-01（issue #1）
- 状态：评审稿（W-02 骨架的直接依据）
- 适用范围：阶段 0 设计；W-10～W-15 实现按本文件落地
- 约束来源：`README.md`、`docs/coordinator/00-overview.md`、`AGENTS.md`

本文回答四个问题：**采集什么、怎么传、怎么存、怎么看和怎么告警**。文中所有接口、表结构、协议字段都是 W-02 起可以直接建包/建表的草案；实现时可以增字段，不能删除已承诺的语义。

---

## 1. 目标、边界与假设

### 1.1 目标

1. 节点侧以 **单个 Go 二进制** 运行 agent，读取本机 tracekit 事件与 nexus flow 脱敏观测，按固定节奏汇总后上报。
2. VPS 侧以 **同一二进制的 server 模式** 接收多节点数据，落 SQLite（WAL），提供时间范围查询、降采样和告警评估。
3. Web/移动端通过 **静态页面 + JSON API** 查看全网带宽、延迟、丢包、节点健康与告警；也可导出纯静态快照发布到锚点 `page-dir`。
4. 告警覆盖丢包、延迟、带宽、节点失联；规则可配置，通知至少一次送达。

### 1.2 非目标（阶段 0/1 明确不做）

- 不做全量包捕获、不做 payload 存储、不做 DPI 内容识别。
- 不做多租户、RBAC、SSO；读接口用可选 token 或反向代理鉴权。
- 不做分布式数据库/多写 HA；server 是单写节点，靠备份和只读查询扩展。
- 不做长期原始明细归档；超过原始保留期的数据只保留 1m/1h 汇总。
- 不做移动端原生 App；移动端指响应式 Web。

### 1.3 容量假设（默认配置）

| 项 | 默认假设 | 说明 |
|---|---|---|
| 节点数 | ≤ 100 | 单 VPS 聚合；超过后先加只读副本/分片，不在本期 |
| 每节点活跃序列 | ≤ 50 | 接口 + 探针 + flow 聚合 + trace 汇总 |
| 总序列数 | ≤ 5,000 | 入库时做基数保护 |
| 采样间隔 | 15s～60s，默认 30s | 接口计数器 30s；探针 30s；flow 60s；trace 60s |
| 写入吞吐 | 5,000 samples/s 峰值 | 30s × 5,000 序列 ≈ 167 samples/s 均值，留 30 倍余量 |
| 原始保留 | 72h | 可配置；排障主用窗口 |
| 1m 汇总保留 | 30d | 中长趋势 |
| 1h 汇总保留 | 730d | 容量规划/年度对比 |

容量估算：5,000 序列 × 2,880 点/天（30s）× 3 天 ≈ 4,320 万原始行；1m 汇总 5,000 × 1,440 × 30 ≈ 2.16 亿行。SQLite 在 10～30GB 量级可接受；超过时优先降低序列数/采样频率，再考虑分库（不在本期）。

### 1.4 术语

| 术语 | 含义 |
|---|---|
| node | 一个 agent 实例，`node_id` 全局唯一且稳定 |
| series | `(node_id, metric, dims)` 唯一确定的一条时间序列 |
| sample | 某个 series 在某个时刻的一个值 |
| counter | 单调递增累计值（允许设备重启后回绕/归零） |
| gauge | 瞬时值 |
| flow | nexus 提供的脱敏流量观测，已按维度聚合，不是原始五元组 |
| rollup | 原始 sample 的分钟/小时聚合 |
| fingerprint | 告警实例身份，`(rule_id, group labels)` 的稳定哈希 |

---

## 2. 总体架构

### 2.1 部署形态

```
                    ┌──────────────────────────── VPS / server 模式 ───────────────────────────┐
                    │  ingest :8080/v1/ingest  →  single writer  →  SQLite (WAL)                │
  node A ──HTTPS──▶ │                                                │                          │
  node B ──HTTPS──▶ │  query engine ←────────────────────────────────┘                          │
  node C ──HTTPS──▶ │       │                    │                    │                         │
                    │  alert evaluator      JSON API            static export                  │
                    │       │                    │                    │                         │
                    │  notifier (webhook)   Web/移动端浏览器      page-dir 快照                 │
                    └───────────────────────────────────────────────────────────────────────────┘

  node 内部：tracekit 读取 ─┐
             nexus flow ────┼→ 归一化为 sample → 磁盘 spool → 批量发送 → 服务端
             本机接口/探针 ─┘
```

三种运行模式，同一二进制：

| 模式 | 用途 | 关键行为 |
|---|---|---|
| `agent` | 节点采集 | 只采集、落 spool、上报；不需要 SQLite |
| `server` | VPS 聚合 | 接收、存储、查询、告警、视图 |
| `all` | 开发/单机演示 | 同进程启动 agent + server，默认监听 loopback |

### 2.2 数据流

1. **采集**：collector 产生 `model.Sample`（接口计数器、探针 RTT/丢包、flow 聚合、trace 汇总）。
2. **归一化**：统一单位、时间戳、维度；执行基数上限与脱敏。
3. **落盘**：按批写入 spool 文件（NDJSON），生成 `batch_id`，先落盘再发送。
4. **上报**：HTTP POST 压缩批量数据；成功后删除 spool 文件；失败指数退避重试，重启后继续。
5. **入库**：校验、按 `batch_id` 去重、单写事务写 `samples`/`series`，更新节点心跳。
6. **汇总**：每分钟从原始数据生成 1m 汇总；每小时生成 1h 汇总；按保留策略清理。
7. **查询**：按时间范围和步长自动选择 raw/1m/1h，返回降采样序列。
8. **告警**：固定周期对规则求值，状态机产生 firing/resolved，写 outbox 并由通知 worker 投递。
9. **视图**：服务端实时模式读取 JSON API；导出模式把同一份查询结果写成静态文件。

### 2.3 模块划分

```
cmd/floweye/                     # main：解析 mode/config，装配依赖
internal/config/                 # JSON 配置、env/flag 覆盖、校验
internal/model/                  # Node/Sample/Series/Query/Alert 等纯类型，无外部依赖
internal/protocol/               # 采集合约：NDJSON 编解码、batch 头、校验、错误码
internal/agent/                  # 采集调度、spool、sender、状态文件
internal/agent/collect/tracekit/ # tracekit NDJSON / bridge 适配
internal/agent/collect/flow/     # nexus flow 适配、脱敏、聚合
internal/agent/collect/host/     # 本机接口计数器、探针（后续 W-10）
internal/server/                 # HTTP server、路由、优雅退出
internal/server/ingest/          # 鉴权、限流、解压、批处理、单写队列
internal/store/sqlite/           # schema/migration、写入、查询、rollup、retention
internal/query/                  # 降采样、counter rate、percentile、结果组装
internal/alert/                  # 规则、状态机、评估器
internal/alert/notify/           # webhook outbox、签名、重试
internal/api/                    # /api/v1/* JSON 契约
internal/view/                   # 静态资源 embed、快照导出
internal/platform/               # 路径、信号、平台差异
web/                             # 无构建步骤的 HTML/CSS/JS，go:embed
docs/                            # 设计、平台、运维文档
```

依赖方向（禁止反向/环）：

```
model ← protocol ← agent
model ← query ← alert ← notify
query + alert ← store/sqlite ← api ← server ← cmd
query + store/sqlite ← view
```

- `internal/model` 不 import 任何项目内包。
- `internal/query` 只放类型与纯算法（rate、百分位、降采样），不 import `store`。
- `store/sqlite` 实现 `query`/`alert` 定义的读取接口，不 import `api` 或 `server`。
- `agent` 不 import `store`/`server`，保证采集侧的依赖面最小。

### 2.4 单二进制与平台

- Go 1.22+，`CGO_ENABLED=0`。
- agent 运行时只需要 stdlib + tracekit：spool 是普通文件，不打开数据库。
- server 需要 SQLite 驱动；`modernc.org/sqlite` 为纯 Go，已验证可交叉编译 `windows/amd64` 与 `android/arm64`（见 §10.3）。
- 单二进制默认包含全部模式，因此会链接 SQLite 驱动；agent 路径不会打开它。若需要更小的纯 agent 包，W-02 可加 `agentonly` 构建标签裁剪 server 包（不作为本期承诺）。
- Android/Termux 默认只跑 agent；`server` 模式在 Android 上不承诺（存储路径/常驻进程限制），但二进制仍可构建。平台差异写入 `docs/PLATFORMS.md`（W-02）。

---

## 3. 核心数据模型

### 3.1 身份与标签

| 字段 | 类型 | 规则 |
|---|---|---|
| `node_id` | string | `n_` + 26 位 base32（128bit 随机）。首次启动生成，存 `data_dir/node.id`（0600）；镜像克隆必须重新生成 |
| `boot_id` | string | `b_` + 16 位 hex；每次进程启动生成，用于区分重启后的序列 |
| `hostname` | string | 采集时的主机名，仅展示；不作为身份 |
| `platform` | string | `runtime.GOOS + "/" + runtime.GOARCH` |
| `labels` | map[string]string | 运维标签：`region`、`role`、`site`、`provider` 等；最多 16 个，key/value 长度 ≤ 64；由 agent 配置声明，server 原样保存 |
| `caps` | []string | `flow`、`trace`、`probe`、`iface`；用于 UI 显示能力 |

`node_id` 不参与鉴权；鉴权用独立 token。节点标签不是安全边界。

### 3.2 Sample 与 Series

```go
type ValueKind string

const (
    KindGauge   ValueKind = "gauge"
    KindCounter ValueKind = "counter"
)

type Sample struct {
    NodeID string
    Metric string            // 例：iface.rx_bytes_total
    Dims   map[string]string // 例：{"iface":"eth0"}
    Kind   ValueKind
    TS     time.Time
    Value  float64
}

type SeriesKey struct {
    NodeID string
    Metric string
    Dims   map[string]string
}
```

规则：

- `metric` 使用小写点分：`<domain>.<subject>_<measure>`；只允许 `[a-z0-9_.]`，长度 ≤ 96。
- 计数器以 `_total` 结尾；速率不落库，查询时计算。
- `dims` key：`[a-z][a-z0-9_]{0,31}`，value：`[A-Za-z0-9_.:/-]{1,64}`；最多 8 个 key。
- `dims` 规范化：key 排序、无空白、JSON 转义；`dims_key = sha256(canonical_json)` 十六进制，用于唯一约束和精确匹配。
- 时间：wire 与存储用 Unix 纳秒 `int64`；API 输出用 Unix 毫秒，避免 JavaScript `Number` 精度问题。
- 数值：`float64`。计数器超过 2^53 后绝对精度下降，但速率误差相对值 < 1e-7，不影响带宽/丢包判断；重置检测只看是否下降。

### 3.3 指标字典（阶段 1 必选）

| metric | kind | 单位 | dims | 说明 |
|---|---|---|---|---|
| `iface.rx_bytes_total` | counter | byte | `iface` | 接口累计接收字节 |
| `iface.tx_bytes_total` | counter | byte | `iface` | 接口累计发送字节 |
| `iface.rx_packets_total` | counter | packet | `iface` | 接收包数 |
| `iface.tx_packets_total` | counter | packet | `iface` | 发送包数 |
| `iface.rx_errors_total` | counter | count | `iface` | 接收错误 |
| `iface.rx_dropped_total` | counter | count | `iface` | 接收丢弃 |
| `iface.tx_dropped_total` | counter | count | `iface` | 发送丢弃 |
| `iface.speed_bps` | gauge | bit/s | `iface` | 链路速率，用于带宽占比 |
| `iface.rx_utilization_ratio` | gauge | ratio 0..1 | `iface` | 接收利用率，agent 用字节增量/speed 计算；speed 未知不输出 |
| `iface.tx_utilization_ratio` | gauge | ratio 0..1 | `iface` | 发送利用率，同上 |
| `probe.rtt_us` | gauge | µs | `target`,`proto` | 探针 RTT |
| `probe.jitter_us` | gauge | µs | `target`,`proto` | RTT 抖动 |
| `probe.loss_ratio` | gauge | ratio 0..1 | `target`,`proto` | 窗口丢包率 |
| `probe.up` | gauge | 0/1 | `target`,`proto` | 探针是否成功 |
| `flow.bytes_total` | counter | byte | `dir`,`proto`,`peer` | 脱敏后的流量聚合 |
| `flow.packets_total` | counter | packet | `dir`,`proto`,`peer` | 同上 |
| `flow.retrans_total` | counter | count | `dir`,`proto`,`peer` | 重传计数（源支持时） |
| `trace.events_total` | counter | count | `event`,`level` | tracekit 事件计数 |
| `trace.duration_us` | gauge | µs | `event` | span 时长样本（用于 p95） |
| `agent.queue_bytes` | gauge | byte | — | spool 积压 |
| `agent.dropped_total` | counter | count | `reason` | 采集/发送丢弃 |
| `node.last_seen_age_s` | gauge | s | — | **虚拟指标**：server 从 `nodes.last_seen_ns` 派生，不落 samples；用于节点失联告警/总览 |
| `server.disk_free_ratio` | gauge | ratio 0..1 | `path` | **虚拟指标**：server 自身数据盘可用比例；用于自身健康告警 |

虚拟指标只由查询/告警层计算，不参与 rollup：`node.last_seen_age_s = (now - last_seen_ns)/1e9`，`node.up = age < 120s ? 1 : 0`；`server.disk_free_ratio` 在 Linux/Android 用 `syscall.Statfs` 读取，Windows 暂不提供（对应规则 `NoData=ok`）。

`trace.*` 的 `event` 维度做 Top-N 截断：默认保留 20 个事件名，其余归为 `_other`，防止高基数。

### 3.4 Flow 观测与脱敏

```go
type FlowObservation struct {
    TS         time.Time
    Direction  string // in / out
    Proto      string // tcp / udp / icmp / other
    Peer       string // 原始对端标识，仅在 agent 内存在
    PeerPort   uint16
    Bytes      uint64
    Packets    uint64
    Retrans    uint32
    RTTus      uint32
}
```

agent 在**离开本机之前**完成脱敏与聚合：

| 模式 | 行为 | 用途 |
|---|---|---|
| `prefix`（默认） | IPv4 保留 `/24`，IPv6 保留 `/64`；公网/私网都按前缀 | 可看网段趋势，不可定位主机 |
| `hash` | `HMAC-SHA256(install_secret, peer)` 截断 12 hex | 需要稳定关联但不可逆 |
| `drop` | 不输出 peer，仅 `dir/proto` | 最严格 |
| `raw` | 原样对端，仅允许 loopback/开发模式 | 禁止生产 |

端口不进入指标维度：`FlowObservation.PeerPort` 仅用于 agent 内部聚合/过滤（例如只统计某类服务），不会出现在上报的 dims 中。绝不采集 payload、DNS 名、URL、TLS SNI。

聚合：agent 按 `(direction, proto, peer, 60s 窗口)` 折叠为计数器增量，再以累计值维护 `flow.bytes_total` 等 series；每个节点每个方向的 peer 基数上限 64，超出归入 `_other`。累计值持久化到 agent 状态文件；重启后从上次值继续，状态丢失则从 0 开始，server 按计数器重置处理。这样服务端永远看不到逐流明细。

---

## 4. 采集协议

### 4.1 传输裁决

| 候选 | 结论 | 理由 |
|---|---|---|
| gRPC/Protobuf | 否 | 引入非 stdlib 依赖与代码生成，违背 D1；运维调试成本高 |
| HTTP + NDJSON + gzip | **采用** | stdlib 全覆盖；可 curl 排障；行级可扩展；gzip 后体积可接受 |
| 裸 TCP 自定义帧 | 否 | 需自建连接管理、TLS、重试、代理穿透，收益低 |
| 消息队列 | 否 | 增加外部组件，单 VPS 场景过重 |

- 端点：`POST /v1/ingest`
- TLS：生产必须 HTTPS；允许 `http://127.0.0.1` 仅用于开发/反代内网。
- 认证：`Authorization: Bearer <ingest_token>`；server 用 `crypto/subtle.ConstantTimeCompare` 比较。token 可全局或按节点前缀配置；阶段 1 先全局 token。
- 压缩：请求体 > 4 KiB 时 agent 使用 gzip；`Content-Encoding: gzip`。
- 内容类型：`application/x-ndjson; charset=utf-8`。
- 批标识：`X-Floweye-Batch: <32 hex>`（16 字节随机）；同一批重试必须复用。
- 节点标识：`X-Floweye-Node: n_...`；与每条记录的 `node` 必须一致。
- 协议版本：记录内 `v:1`；`X-Floweye-Proto: 1` 可选，便于反代观测。

### 4.2 批次与记录

一批 = 一个 gzip 后的 NDJSON 文件，最多 **1,000 条记录** 或 **8 MiB 未压缩**；agent 默认每 1s 或 500 条 flush 一次。每行是一条独立 JSON 记录，行内不换行。agent 先序列化再按 8 MiB 切批；单个 series 的 points 过多时拆成多条 `metrics` 记录。`Content-Length` 不得省略，服务端用 `MaxBytesReader` 双重限制。

公共字段：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `v` | int | 是 | 协议版本，当前 `1` |
| `type` | string | 是 | `hello` / `metrics` / `heartbeat` / `notice` |
| `node` | string | 是 | `node_id` |
| `seq` | uint64 | 是 | 节点内单调递增；重启后从持久化状态继续；仅用于观测/排序，不要求连续 |
| `ts` | int64 | 是 | 记录生成时间，Unix 纳秒 |

`hello`：建立/刷新节点元数据，连接建立后立即发送，之后每 5 分钟一次。

```json
{"v":1,"type":"hello","node":"n_3f2...","seq":1,"ts":1765500000000000000,"hostname":"hk-1","platform":"linux/amd64","agent_version":"0.1.0","boot_id":"b_9a1c...","labels":{"region":"hk","role":"edge"},"caps":["iface","probe","flow","trace"]}
```

`metrics`：一批序列点。每条记录最多 200 个 series，每个 series 最多 500 个点。

```json
{"v":1,"type":"metrics","node":"n_3f2...","seq":2,"ts":1765500000000000000,
 "series":[
   {"metric":"iface.rx_bytes_total","kind":"counter","dims":{"iface":"eth0"},
    "points":[[1765499970000000000,918273645],[1765500000000000000,918299123]]},
   {"metric":"probe.rtt_us","kind":"gauge","dims":{"target":"1.1.1.1","proto":"icmp"},
    "points":[[1765499970000000000,12800]]}
 ]}
```

`heartbeat`：30s 一次，报告队列与丢弃，兼作存活信号。

```json
{"v":1,"type":"heartbeat","node":"n_3f2...","seq":3,"ts":1765500030000000000,
 "uptime_s":3600,"queue_bytes":1048576,"dropped_total":0,"sent_total":12000}
```

`notice`：agent 自身异常（采集降级、权限不足、spool 满等），用于 UI 提示；不进入指标。

```json
{"v":1,"type":"notice","node":"n_3f2...","seq":4,"ts":1765500030000000000,
 "level":"warn","code":"flow_degraded","message":"nexus flow source unavailable"}
```

未知 `type`：server 忽略并计数，整批仍可接受；未知字段一律忽略（向后兼容）。字段缺失/类型错误：该记录拒绝，批内其他记录继续。

### 4.3 响应、幂等与重试

成功 `202 Accepted`：

```json
{"v":1,"batch_id":"9f2c...","accepted":42,"duplicates":0,"rejected":0,
 "server_time_ns":1765500001234567890}
```

- 同一节点的同一 `batch_id` 重放：返回 `202`，`accepted:0`，`duplicates:<记录数>`，`rejected` 取首次入库时记录的值，不重复写库。这样即使首次响应丢失，agent 也能看到原始拒绝数。
- 部分坏记录：`accepted` 为成功数，`rejected` 为拒绝数，附最多 10 条 `errors:[{"index":3,"seq":12,"reason":"bad_metric"}]`。
- 语义：**批级至少一次**。agent 收到 2xx 才删除 spool 文件；网络超时/5xx 用同一 `batch_id` 重试。
- 退避：1s、2s、4s……上限 5 分钟，带 ±20% 抖动；连续失败时保留数据，spool 满后丢最旧批并累加 `agent.dropped_total{reason="spool_full"}`。
- 服务端错误码：

| 状态 | 场景 | agent 行为 |
|---|---|---|
| 400 | JSON/字段非法、批超限 | 记录日志并丢弃该批（避免毒批阻塞） |
| 401/403 | token 错误 | 停止发送并告警到本地日志；不丢数据 |
| 413 | 请求体过大 | 按 series 二分拆批后重试 |
| 429 | 限流 | 按 `Retry-After` 退避 |
| 503 | 写队列满/DB busy | 退避重试，不丢数据 |

### 4.4 顺序、时钟与离线

- `seq` 单调递增，agent 把 `next_seq` 与 spool 一起持久化；进程重启沿用。
- 服务端不要求批按 `seq` 到达；入库以 `batch_id` 去重，以 sample 的 `(series, ts)` 幂等。
- 时钟：sample 使用 agent 本地时钟。server 记录 `received_ns`，用 `received_ns - ts` 估算偏移并写入 `nodes.clock_skew_ms`；`|skew| > 120s` 时节点标记 `clock_bad`，UI 显示，告警可配置。
- 响应的 `server_time_ns` 供 agent 估算偏移；若连续 3 次偏差 > 5s，agent 在后续样本时间上应用偏移（只调整未来样本，不回改已落盘数据），并输出 `notice{code:"clock_adjusted"}`。
- 离线：spool 默认上限 256 MiB；恢复后按 FIFO 补传。超过保留期（默认 72h）的 spool 文件直接丢弃并计数，避免无限追赶。
- 时间戳校验：`ts` 晚于 server 当前时间 5 分钟的记录拒绝（`future_ts`）；早于原始保留期（72h）的记录接受但只落原始表并立即由保留任务清理，不参与新 rollup。这样既防恶意未来时间，也不因短暂停机丢补传数据。

### 4.5 安全与资源限制

- `http.MaxBytesReader` 限制压缩后 4 MiB、解压后 8 MiB；gzip 读取用 `io.LimitReader` 防压缩炸弹。
- 单节点限流：默认 100 批/分钟、5,000 samples/s；超出返回 429。
- 请求超时 30s；header 超时 10s；idle 超时 120s。
- 只接受 `POST`；关闭 `TRACE` 等非必要方法；不返回详细内部错误（只给稳定错误码）。
- token 不写日志；配置支持 `FLOWEYE_AUTH_INGEST_TOKEN` 环境变量，避免出现在进程参数。
- 反代场景默认不信任 `X-Forwarded-*`；需要时显式 `trust_proxy: true` 并限制来源网段。

### 4.6 一次上报的时序

```
agent                                   server
  │  collect samples                       │
  │  write spool/<seq>-<batch>.ndjson      │
  │  (fsync file + dir)                    │
  │──── POST /v1/ingest ──────────────────▶│
  │     X-Floweye-Batch/Node, Bearer       │
  │     gzip(NDJSON)                       │
  │                                        │  auth/limit/decompress/validate
  │                                        │  check ingest_batches(node_id,batch_id)
  │                                        │  BEGIN IMMEDIATE
  │                                        │  upsert node/series/samples
  │                                        │  insert ingest_batches
  │                                        │  COMMIT
  │◀──── 202 {accepted,duplicates} ───────│
  │  delete spool file                     │
  │  next batch                            │
  │                                        │
  │  失败/超时: 同一 batch_id 指数退避重试   │
  │  401: 停止发送，保留 spool，写本地告警    │
```

服务端在 `COMMIT` 之后才回 202，保证 agent 删除 spool 时数据已持久化；崩溃发生在 COMMIT 前则 agent 重试，靠 `(node_id,batch_id)` 去重。图示为单批路径；实际写协程按 §5.3 组提交，多个批共享一个事务、各自回 ack。

---

## 5. 时序存储

### 5.1 存储裁决

采用 **SQLite + WAL + `modernc.org/sqlite`（纯 Go）**。理由：

- 单文件、易备份、随二进制部署，符合单 VPS 场景。
- WAL 允许一写多读，查询不被写入完全阻塞。
- SQL 适合时间范围过滤、分组聚合、rollup 与保留清理。
- 纯 Go 驱动无 CGO，windows/amd64 与 android/arm64 可交叉编译。

限制与对策：

| 限制 | 对策 |
|---|---|
| 单写者 | 专用写连接 `MaxOpenConns(1)`；HTTP 请求进入有界队列，单写协程提交 |
| WAL 增长 | 定期 `wal_checkpoint(TRUNCATE)`；长读事务限时；监控 `-wal` 大小 |
| 大 DELETE 锁 | 分批删除（每批 5 万行）+ 短暂让出；`auto_vacuum=INCREMENTAL` |
| 文件锁/网络盘 | 数据目录必须是本地盘；NFS/SMB 不支持 |
| 精度 | 计数器和 gauge 都用 `REAL`；速率误差可忽略（§3.2） |

打开参数：

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
PRAGMA temp_store=MEMORY;
PRAGMA auto_vacuum=INCREMENTAL;   -- 新库首次建表前设置
```

两个连接池：

- `writeDB`：`MaxOpenConns(1)`，负责 ingest、rollup、retention、alert 状态写入；rollup/retention 通过同一写队列串行、分块提交，避免长事务阻塞 ingest。
- `readDB`：`MaxOpenConns(4)`，`PRAGMA query_only=ON`，负责 API 查询与视图导出。

### 5.2 Schema（v1）

```sql
PRAGMA user_version = 1;

CREATE TABLE meta (
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE nodes (
  node_id       TEXT PRIMARY KEY,
  hostname      TEXT NOT NULL,
  platform      TEXT NOT NULL,
  agent_version TEXT NOT NULL DEFAULT '',
  boot_id       TEXT NOT NULL DEFAULT '',
  labels        TEXT NOT NULL DEFAULT '{}',  -- canonical JSON
  caps          TEXT NOT NULL DEFAULT '[]',  -- canonical JSON
  first_seen_ns INTEGER NOT NULL,
  last_seen_ns  INTEGER NOT NULL,
  clock_skew_ms INTEGER NOT NULL DEFAULT 0,
  clock_bad     INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE streams (
  node_id     TEXT PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
  last_seq    INTEGER NOT NULL DEFAULT 0,
  last_batch  TEXT NOT NULL DEFAULT '',
  updated_ns  INTEGER NOT NULL
) WITHOUT ROWID;

-- 批级幂等：重试同一 batch_id 不重复写
CREATE TABLE ingest_batches (
  node_id     TEXT NOT NULL,
  batch_id    TEXT NOT NULL,
  received_ns INTEGER NOT NULL,
  records     INTEGER NOT NULL,
  accepted    INTEGER NOT NULL,
  rejected    INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(node_id, batch_id)
) WITHOUT ROWID;
CREATE INDEX ingest_batches_received ON ingest_batches(received_ns);

CREATE TABLE series (
  series_id  INTEGER PRIMARY KEY,
  node_id    TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
  metric     TEXT NOT NULL,
  dims_key   TEXT NOT NULL DEFAULT '',
  dims       TEXT NOT NULL DEFAULT '{}',  -- canonical JSON
  kind       TEXT NOT NULL CHECK(kind IN ('gauge','counter')),
  created_ns INTEGER NOT NULL,
  last_ns    INTEGER NOT NULL,
  UNIQUE(node_id, metric, dims_key)
);
CREATE INDEX series_lookup ON series(node_id, metric);

CREATE TABLE samples (
  series_id INTEGER NOT NULL REFERENCES series(series_id) ON DELETE CASCADE,
  ts_ns     INTEGER NOT NULL,
  value     REAL NOT NULL,
  PRIMARY KEY(series_id, ts_ns)
) WITHOUT ROWID;
CREATE INDEX samples_ts ON samples(ts_ns);

CREATE TABLE rollup_1m (
  series_id INTEGER NOT NULL REFERENCES series(series_id) ON DELETE CASCADE,
  bucket_ns INTEGER NOT NULL,
  n         INTEGER NOT NULL,
  sum       REAL NOT NULL,
  min       REAL NOT NULL,
  max       REAL NOT NULL,
  last      REAL NOT NULL,
  p50       REAL,
  p95       REAL,
  p99       REAL,
  PRIMARY KEY(series_id, bucket_ns)
) WITHOUT ROWID;
CREATE INDEX rollup_1m_bucket ON rollup_1m(bucket_ns);

CREATE TABLE rollup_1h (
  series_id INTEGER NOT NULL REFERENCES series(series_id) ON DELETE CASCADE,
  bucket_ns INTEGER NOT NULL,
  n         INTEGER NOT NULL,
  sum       REAL NOT NULL,
  min       REAL NOT NULL,
  max       REAL NOT NULL,
  last      REAL NOT NULL,
  p50       REAL,
  p95       REAL,
  p99       REAL,
  PRIMARY KEY(series_id, bucket_ns)
) WITHOUT ROWID;
CREATE INDEX rollup_1h_bucket ON rollup_1h(bucket_ns);

CREATE TABLE rollup_state (
  name          TEXT PRIMARY KEY,
  last_bucket_ns INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE rules (
  rule_id    TEXT PRIMARY KEY,
  name       TEXT NOT NULL,
  enabled    INTEGER NOT NULL DEFAULT 1,
  severity   TEXT NOT NULL,
  spec       TEXT NOT NULL,  -- canonical JSON，见 §6.1
  created_ns INTEGER NOT NULL,
  updated_ns INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE alert_state (
  fingerprint    TEXT PRIMARY KEY,
  rule_id        TEXT NOT NULL,
  group_key      TEXT NOT NULL,
  state          TEXT NOT NULL,  -- inactive/pending/firing/resolved/no_data
  active_since_ns INTEGER NOT NULL DEFAULT 0,
  last_true_ns   INTEGER NOT NULL DEFAULT 0,
  last_eval_ns   INTEGER NOT NULL DEFAULT 0,
  last_value     REAL,
  notified_state TEXT NOT NULL DEFAULT '',
  updated_ns     INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX alert_state_rule ON alert_state(rule_id, state);

CREATE TABLE alert_events (
  event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  fingerprint TEXT NOT NULL,
  rule_id    TEXT NOT NULL,
  state      TEXT NOT NULL,
  severity   TEXT NOT NULL,
  value      REAL,
  started_ns INTEGER NOT NULL,
  ended_ns   INTEGER,
  labels     TEXT NOT NULL,
  annotations TEXT NOT NULL,
  created_ns INTEGER NOT NULL
);
CREATE INDEX alert_events_time ON alert_events(created_ns);

CREATE TABLE notifiers (
  notifier_id TEXT PRIMARY KEY,
  kind        TEXT NOT NULL,  -- webhook
  url         TEXT NOT NULL,
  secret      TEXT NOT NULL DEFAULT '',
  headers     TEXT NOT NULL DEFAULT '{}',
  enabled     INTEGER NOT NULL DEFAULT 1
) WITHOUT ROWID;

CREATE TABLE notifications (
  notification_id TEXT PRIMARY KEY,
  fingerprint     TEXT NOT NULL,
  status          TEXT NOT NULL,  -- pending/delivered/dead
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_ns INTEGER NOT NULL,
  payload         TEXT NOT NULL,
  last_error      TEXT NOT NULL DEFAULT '',
  created_ns      INTEGER NOT NULL,
  updated_ns      INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX notifications_due ON notifications(status, next_attempt_ns);
```

设计说明：

- `samples` 使用 `WITHOUT ROWID`，主键即覆盖索引，范围扫描只读 B-tree。
- `series` 按 `(node_id, metric, dims_key)` 唯一；精确维度查询直接命中唯一索引，部分维度过滤在 Go 层完成（基数受控）。
- `rollup_1m/1h` 保存 `p50/p95/p99`。百分位在 **rollup 时从原始点计算**，不是对已有百分位再平均；跨保留期的长范围查询使用 `max(p95)` 作为保守上界，并在 API 标记 `approx:true`。
- 告警状态与规则也落在同一库，重启后继续；通知 outbox 保证进程崩溃不丢待发通知。

### 5.3 写入路径

1. server 启动：打开 `writeDB`/`readDB`，读取 `PRAGMA user_version`，按需执行内嵌 migration（事务内，失败回滚并退出）。
2. `POST /v1/ingest` 校验后把批放入 `ingestCh`（容量 256）；队列满返回 503。
3. 单写协程做**组提交**：等待到首批后，继续非阻塞取最多 32 批 / 5,000 个 sample / 10ms，合并为一个事务：
   - 逐批查 `(node_id,batch_id)`；已存在则记入待回 ack，不重复写；
   - `BEGIN IMMEDIATE`；
   - upsert `nodes`/`streams`；
   - 对每个 series：`INSERT OR IGNORE INTO series(...)`，再批量 `SELECT series_id`；更新 `last_ns = max(last_ns, ts)`；
   - 对每个点：`INSERT OR IGNORE INTO samples(series_id, ts_ns, value)`；
   - 写 `ingest_batches`（含 accepted/rejected），更新 `nodes.last_seen_ns`/`clock_skew_ms`；
   - `COMMIT` 后统一回 202。
4. 组事务失败：回滚，按批拆开重试一次；仍失败则返回 503，让 agent 保留 spool。校验在入队前完成，毒批不会拖垮整组。
5. 重复点：`INSERT OR IGNORE` 保留首值；同一秒内同 series 的重复时间戳由 agent 保证不产生（采样对齐）。

写入预算：5,000 samples/s、约 20～50 批/s；组提交把事务数降到 20～50/s 以下，单事务 20～80ms，WAL 下读查询不受阻塞。若单事务持续 >200ms，`status` 页面提示降低采样频率或检查磁盘。

### 5.4 汇总与保留

- **1m rollup**：每分钟第 5 秒处理上一个完整分钟。按 `series_id` 聚合原始点：`n/sum/min/max`，`last` 取最大 `ts_ns` 的值，百分位用 Go 排序计算（单 series 单分钟点数上限 10,000，超出按固定步长抽样并记 `n` 为实际点数）。`INSERT OR REPLACE`，可重算。
- **1h rollup**：每小时第 30 秒处理上一个完整小时，直接从原始点计算（原始保留 72h，足够覆盖）；若原始已缺失，退化为从 1m 行合并，`p*` 置 NULL。
- **补算**：`rollup_state` 记录最后完成的 bucket；启动时从该 bucket 补到当前，最多补 72h，避免长时间停机后空洞。
- **保留**：每天清理一次，按主键范围分批：
  - raw > 72h；
  - 1m > 30d；
  - 1h > 730d；
  - `ingest_batches` > 7d；
  - alert events > 365d（可配置）；
  - `series.last_ns` 超过 30d 的孤立序列（cascade 删除 samples/rollup）；
  - `nodes.last_seen_ns` 超过 30d 的节点（cascade 删除该节点全部数据）。
- 清理每批 5 万行，批间 `time.Sleep(20ms)` 让出写锁；`samples` 用 `samples_ts` 索引按 `(series_id,ts_ns)` 行值分批删除，rollup 用 bucket 索引；大批清理后执行 `PRAGMA wal_checkpoint(TRUNCATE)`；每周 `PRAGMA incremental_vacuum(1000)`。
- 备份：`VACUUM INTO '/path/backup-YYYYMMDD.db'`（在线、一致性快照）；备份文件校验 `PRAGMA integrity_check`。恢复流程写入运维文档（W-11）。

### 5.5 查询与降采样

查询输入：

```go
type Query struct {
    NodeIDs []string
    Metric  string
    Dims    map[string]string // 精确或部分匹配
    From    time.Time
    To      time.Time
    Step    time.Duration
    Reduce  Reduce // avg/min/max/sum/last/rate/p50/p95/p99
    Limit   int    // series 上限，默认 100
}
```

数据源选择：

| 条件 | 表 | 说明 |
|---|---|---|
| `now-From ≤ 72h` 且 `Step < 60s` | `samples` | 原始精度 |
| `Step` 在 `[60s, 1h)` | `rollup_1m` | 分钟粒度 |
| `Step ≥ 1h` 或范围 > 30d | `rollup_1h` | 小时粒度 |

如果请求的 `Step` 小于可用数据粒度（例如范围 > 72h 但 `Step=30s`），自动提升到该范围可用的最小粒度，并在响应的 `step_s` 与 `approx:true` 中体现。> 30d 的 p95 只保证保守上界。

虚拟指标 `node.last_seen_age_s`/`node.up` 不查 samples/rollup，直接从 `nodes.last_seen_ns` 计算当前值；只用于总览和节点失联告警。

聚合规则：

- gauge：`avg`（默认）、`min`、`max`、`last`；`p95` 仅在原始/1m 有百分位时可用。
- counter：先转 rate 再聚合。单桶内 `rate = (last-first)/dt`；跨桶用相邻桶 `last` 差值；若当前值 < 前值，判定重置，`delta = 当前值`。`sum` 对 counter 表示窗口内增量总和。
- 空桶：不补零（避免把无数据画成 0）；API 返回稀疏点，UI 断线显示。`no_data` 由告警层处理。
- 步长对齐到 Unix epoch 的整数倍；默认 `step = max(15s, range/600)`，单请求最多 2,000 点。
- SQL 全部使用占位符；metric 经正则校验；dims 精确匹配用 `dims_key`，部分匹配在 Go 层过滤 `series`（单次最多 100 条 series）。

查询 API 响应（`t_ms` 为 Unix 毫秒）：

```json
{"v":1,"generated_at":"2026-12-13T10:00:00Z",
 "data":{"step_s":60,"unit":"B/s","approx":false,
   "series":[{"metric":"iface.rx_bytes_total","dims":{"iface":"eth0"},"kind":"counter",
              "points":[[1765619999000,1234.5],[1765620059000,1198.2]]}]}}
```

### 5.6 关键算法（伪代码）

**counter → rate（含重置）**

```
prevTS, prevV := 上一桶/采样点
if curV < prevV {              // 设备重启/计数器归零
    delta = curV
} else {
    delta = curV - prevV
}
rate = delta * 1e9 / (curTS - prevTS)   // 单位/秒
if rate < 0 { rate = 0 }                // 防御性兜底
```

窗口 rate 用 `(last - first + resets)` 计算；每个 reset 把之前的累计值整段计入增量，避免少算。跨桶查询不能用 `avg(rate)` 代替 `sum(delta)/sum(dt)`（会低估长桶）。

**百分位（rollup 时）**

```
values := 该 series 在该 bucket 内的所有原始值
sort(values)
p(q) = values[clamp(ceil(q*len(values))-1, 0, len-1)]   // nearest-rank
```

单 bucket 超过 10,000 点时按固定步长抽样，保证 O(n log n) 有界；抽样后在 rollup 行标记 `n` 为实际参与点数。长范围查询只合并 1h 的 `p95` 时取 `max`，API `approx:true`。

**降采样**

```
step = clamp(requestedStep, 15s, 1h)
if range/step > 2000 { step = range/2000 }   // 自动放宽
bucket = floor(ts/step)*step
gauge: avg/min/max/last 按 reduce
counter: rate = (last-first)/dt，空桶跳过
```

**告警 fingerprint**

```
groupKey = canonical_json(sorted(group labels))
fp = hex(sha256(ruleID + "\x00" + groupKey))[:32]
```

**时钟偏移**

```
skew = received_ns - record.ts
if abs(skew) > 120s { mark clock_bad }
if 连续3次 abs(skew) > 5s { agent 对后续样本应用 skew }
```

---

## 6. 告警

### 6.1 规则模型

```go
type Rule struct {
    ID            string
    Name          string
    Enabled       bool
    Severity      string            // info/warning/critical
    Selector      Selector          // node labels / node ids / metric
    Metric        string
    Dims          map[string]string
    Reduce        Reduce            // avg/max/min/last/sum/count/rate/p95
    Window        time.Duration     // 评估窗口，例如 5m
    Step          time.Duration     // 查询步长，默认 30s
    Comparator    string            // gt/gte/lt/lte/eq/ne
    Threshold     float64
    For           time.Duration     // 持续满足多久才 firing
    KeepFiringFor time.Duration     // 条件恢复后保持 firing 多久
    Cooldown      time.Duration     // 恢复通知后抑制再次通知
    NoData        string            // ok/no_data/alert
    GroupBy       []string          // dims key
    Labels        map[string]string
    Annotations   map[string]string // summary/description/runbook
    Notifiers     []string
}

type Selector struct {
    NodeIDs []string
    Labels  map[string]string // 精确匹配
}
```

规则以 canonical JSON 存在 `rules.spec`；启动时从内置模板幂等 seed（按 `rule_id` 不覆盖用户修改）。阶段 1 通过配置文件/API 只读展示；写接口在 W-13 增加管理员 token。

内置模板：

| ID | 条件 | 严重度 | 说明 |
|---|---|---|---|
| `builtin.loss.warn` | `probe.loss_ratio > 0.02` for 2m | warning | 2% 丢包 |
| `builtin.loss.critical` | `probe.loss_ratio > 0.10` for 1m | critical | 10% 丢包 |
| `builtin.rtt.p95` | `probe.rtt_us` p95 > 100,000µs for 5m | warning | 100ms 延迟 |
| `builtin.bw.saturation` | `iface.rx_utilization_ratio > 0.80` for 5m | warning | 带宽接近饱和（TX 用同规则复制） |
| `builtin.node.down` | `node.last_seen_age_s > 120` for 1m | critical | 失联 |
| `builtin.disk.low` | `server.disk_free_ratio < 0.10` for 5m | critical | 自身健康（W-13） |

### 6.2 评估与状态机

- 默认每 30s 评估一次，按 `eval_interval` 对齐；单次评估有超时（10s），慢规则不阻塞其他规则。
- 对每条规则：selector 展开节点 → 按 `GroupBy` 分组 → 查询 `[now-Window, now]` → reduce 为标量 → 比较阈值。
- 每个 `(rule_id, group)` 维护独立状态，fingerprint = `hex(sha256(rule_id + "\x00" + canonical(group_labels)))[:32]`。

状态迁移：

| 当前 | 条件 | 新状态 | 动作 |
|---|---|---|---|
| inactive | true | pending | 记录 `active_since`，不发通知 |
| pending | false | inactive | 清空 |
| pending | true 且持续 ≥ For | firing | 发 firing 通知 |
| firing | true | firing | 更新 `last_value` |
| firing | false 且持续 ≥ KeepFiringFor | resolved | 发 resolved 通知 |
| 任意 | 无数据且 NoData=no_data | no_data | 可选通知；恢复后重新 pending |
| resolved | true | pending | 重新走流程；Cooldown 内只抑制通知，不阻止状态迁移 |

- 重启恢复：从 `alert_state` 读取 `last_eval_ns`/`last_true_ns`；若停机超过 `3×eval_interval`，先补评估一次再决定，避免把“服务重启”误判为“条件恢复”。
- 抖动抑制：`Cooldown` 只抑制通知，不阻止状态迁移；`KeepFiringFor` 用于吸收瞬时恢复。
- 评估失败（DB 错误/查询超时）：保留原状态，记录 `last_error`，不产生 resolved；连续失败 3 次标记规则 `degraded` 并在 UI 展示。
- `NoData` 策略：`ok` 表示无数据不改变状态，只更新 `last_eval_ns`；`no_data` 进入 no_data 并按规则通知（默认不发 resolved）；`alert` 把无数据当作条件为真。节点失联由独立 `node.last_seen_age_s` 规则覆盖，不依赖业务指标缺数据。
- 告警事件写入 `alert_events`，`started_ns`/`ended_ns` 用于时间线；firing 期间每次评估更新 `last_value`，不重复写事件。

### 6.3 通知（outbox）

- 评估产生通知时，在同一事务写 `notifications`（payload 为最终 JSON）并更新 `alert_state.notified_state`；worker 异步投递。
- 这样进程崩溃/重启不会丢通知；同一 fingerprint + state + active_since 只入队一次。
- Webhook 请求：

```http
POST <url>
Content-Type: application/json
X-Floweye-Signature: sha256=<hex hmac>
X-Floweye-Delivery: <notification_id>
```

```json
{"version":1,"status":"firing","severity":"critical",
 "rule":{"id":"builtin.loss.critical","name":"packet loss critical"},
 "fingerprint":"9f2c...","labels":{"node":"hk-1","target":"1.1.1.1"},
 "annotations":{"summary":"packet loss 12.4% on hk-1 → 1.1.1.1"},
 "value":0.124,"starts_at":"2026-12-13T09:55:00Z","ends_at":null,
 "generated_at":"2026-12-13T10:00:00Z"}
```

- 超时 10s；2xx 视为成功；429/5xx 重试，退避 1m/5m/15m/1h/6h，最多 8 次；其他 4xx 直接 dead。
- 签名：`HMAC-SHA256(secret, body)`，接收方可选校验；secret 存 `notifiers.secret`，日志脱敏。
- 阶段 1 只实现 webhook；邮件/IM 通过 webhook 网关接入，不引入新依赖。

### 6.4 告警正确性要点

- 所有阈值比较用 `float64`，但丢包率/带宽比在 UI 显示时保留 2 位小数；比较不做四舍五入。
- 时间窗口左闭右开，避免相邻评估重复计数。
- `For` 用 `last_true_ns - active_since_ns` 判定，避免因评估周期抖动提前触发。
- 规则之间不做抑制/依赖（inhibition）阶段 1 不做；用 `node.down` 规则单独抑制业务告警可作为 W-13 增强。
- 告警评估读取只读连接，避免和 ingest 写锁互相阻塞。

---

## 7. 视图

### 7.1 信息架构

| 页面 | 内容 | 数据来源 |
|---|---|---|
| 总览 `/` | 节点在线数、全网 RX/TX 带宽、告警数、Top 节点/接口、最近告警 | `/api/v1/overview` |
| 节点 `/nodes/{id}` | 接口带宽/错误/丢弃、探针 RTT/抖动/丢包、flow Top peer、trace 错误率 | `/api/v1/nodes/{id}` + `/series` |
| 告警 `/alerts` | active/resolved 列表、时间线、规则名、节点、当前值 | `/api/v1/alerts` |
| 规则 `/rules` | 规则列表、阈值、状态（阶段 1 只读） | `/api/v1/rules` |
| 状态 `/status` | server 版本、DB 大小、WAL、队列深度、采集延迟、基数 | `/api/v1/status` |

### 7.2 技术裁决

- **纯静态资源**：`web/` 下 HTML/CSS/ES Module JS，`//go:embed` 进二进制；无 npm、无打包器、无 CDN。
- 图表用 Canvas 2D 自绘（折线/面积/柱状/热力），不引入图表库；移动端用 `ResizeObserver` 自适应。
- 不使用前端框架；状态用简单模块 + `fetch` 轮询（默认 10s，可配置），页面隐藏时暂停。
- 时间统一显示本地时区，API 传 UTC；单位自动换算（B/s、KiB/s、MiB/s、Gbps），悬停/点按显示精确值。
- 可访问性：图表提供数据表 fallback；颜色不是唯一信息载体；键盘可操作；对比度 ≥ WCAG AA。
- 颜色/主题：CSS 自定义属性，支持 `prefers-color-scheme`；移动端断点 720px/1200px。

### 7.3 JSON API 契约

统一响应：

```json
{"v":1,"generated_at":"2026-12-13T10:00:00Z","data":{}}
```

错误：

```json
{"v":1,"error":{"code":"bad_request","message":"invalid metric"}}
```

| 方法/路径 | 说明 |
|---|---|
| `GET /api/v1/overview?range=1h` | 汇总卡片 + Top N |
| `GET /api/v1/nodes` | 节点列表、在线状态、最后上报、标签 |
| `GET /api/v1/nodes/{id}?range=1h` | 单节点聚合 |
| `GET /api/v1/series?metric=&node=&dims=&from=&to=&step=&reduce=` | 时间序列 |
| `GET /api/v1/alerts?state=active&limit=100` | 告警列表 |
| `GET /api/v1/rules` | 规则列表 |
| `GET /api/v1/status` | 自身健康/容量 |
| `GET /healthz` | 进程存活（不查 DB） |
| `GET /readyz` | DB 可读、migration 完成 |

约定：

- 所有列表有稳定排序；分页用 `limit`/`before`（时间游标）。
- `dims` 查询参数格式为 `k=v,k2=v2`（URL 编码）；提供全部维度时走 `dims_key` 精确命中，只提供部分时在 Go 层过滤。
- `generated_at` 必填；`approx` 表示百分位/降采样近似；`step_s` 为实际返回步长（可能因数据粒度被提升）。
- 不做 GraphQL；不做服务端 HTML 模板渲染（静态文件 + JSON）。
- 读鉴权：配置 `read_token` 时要求 `Authorization: Bearer`；浏览器端由反代 Basic Auth 或登录页换取短期 cookie（W-12 决定），静态导出模式无鉴权、无敏感数据。
- 缓存：带 hash 的静态资源 `Cache-Control: public, max-age=31536000, immutable`；API `no-store`；支持 `ETag`（基于 `generated_at` + 查询参数）。
- 安全头：`Content-Security-Policy: default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'`；`X-Content-Type-Options: nosniff`；`Referrer-Policy: no-referrer`。

### 7.4 静态快照导出（page-dir）

`floweye export --out DIR --range 24h [--force]`：

```
DIR/
  index.html
  assets/app.<hash>.js
  assets/app.<hash>.css
  data/manifest.json
  data/overview.json
  data/nodes.json
  data/node/<node_id>.json
  data/alerts.json
```

- `manifest.json` 最后写入，包含 `v`、`generated_at`、`mode:"static"`、`range`、文件列表；读者以 manifest 为准，避免读到半成品。
- 所有路径相对；JS 通过 `window.FLOWEYE_MODE="static"` 切换数据源，不请求 `/api`。
- 写文件采用“临时文件 + rename”；`--out` 非空时必须 `--force`，先写 `DIR.tmp-<pid>` 再替换，Windows 上替换目录前先清理旧目录（平台文档说明）。
- 静态模式没有实时告警评估：告警状态是导出时刻的快照；需要实时看板用 server 模式。
- 导出内容与 API 使用同一查询/序列化代码，保证两种模式字段一致；导出前可选 `--redact-labels` 去掉运维标签。

---

## 8. Go 接口草案

以下代码是包边界草案，不是最终实现；W-02 建骨架时按此定义，W-10～W-13 填充。

### 8.1 model

```go
package model

type NodeID string
type Metric string
type ValueKind string

type Node struct {
    ID           NodeID
    Hostname     string
    Platform     string
    AgentVersion string
    BootID       string
    Labels       map[string]string
    Caps         []string
    FirstSeen    time.Time
    LastSeen     time.Time
    ClockSkew    time.Duration
}

type Sample struct {
    NodeID NodeID
    Metric Metric
    Dims   map[string]string
    Kind   ValueKind
    TS     time.Time
    Value  float64
}

type Batch struct {
    ID      string
    NodeID  NodeID
    Records []Record
}

type Record struct {
    Version int
    Type    string
    NodeID  NodeID
    Seq     uint64
    TS      time.Time
    Hello   *Hello
    Metrics []SeriesPoints
    Beat    *Heartbeat
    Notice  *Notice
}

type Hello struct {
    Hostname     string
    Platform     string
    AgentVersion string
    BootID       string
    Labels       map[string]string
    Caps         []string
}

type Heartbeat struct {
    UptimeS      int64
    QueueBytes   int64
    DroppedTotal uint64
    SentTotal    uint64
}

type Notice struct {
    Level   string
    Code    string
    Message string
}

type SeriesPoints struct {
    Metric Metric
    Kind   ValueKind
    Dims   map[string]string
    Points []Point // T 为 Unix 纳秒，Value 为原始值
}

type Point struct {
    T     int64
    Value float64
}
```

### 8.2 protocol

```go
package protocol

type Codec interface {
    Encode(w io.Writer, b model.Batch) error
    Decode(r io.Reader, fn func(model.Record) error) error
}

type Validator interface {
    Validate(b model.Batch) (accepted int, rejects []Reject, err error)
}

type Reject struct {
    Index  int
    Seq    uint64
    Reason string
}

var (
    ErrTooLarge   = errors.New("protocol: batch too large")
    ErrBadVersion = errors.New("protocol: unsupported version")
    ErrBadNode    = errors.New("protocol: node mismatch")
)
```

实现要求：`Decode` 使用 `json.Decoder.UseNumber()`；单行上限 1 MiB；未知字段忽略；未知 type 返回可忽略错误类型 `ErrUnknownType`，由上层计数而非整批失败。

### 8.3 collector 与 agent

```go
package agent

type Collector interface {
    Name() string
    Collect(ctx context.Context, emit func(model.Sample) error) error
}

type Source interface {
    // Read 返回自 since 以来的观测；实现负责去重/游标。
    Read(ctx context.Context, since time.Time) ([]model.Sample, error)
}

type Spool interface {
    Append(ctx context.Context, b []byte) (id string, err error)
    Peek(ctx context.Context) (id string, data []byte, err error)
    Ack(ctx context.Context, id string) error
    Stats() SpoolStats
    Close() error
}

type Sender interface {
    Send(ctx context.Context, batchID string, body []byte) (Ack, error)
}

type Ack struct {
    Accepted   int
    Duplicates int
    Rejected   int
    ServerTime time.Time
}
```

`Spool` 默认实现：目录下 `<seq>-<batch_id>.ndjson`，先写 `.tmp` 再 `rename`，启动时扫描并排序；删除只在 2xx 后。`SpoolStats` 暴露字节数/批数/最旧时间，用于 heartbeat 和背压。

tracekit 适配：

```go
package collect

type TraceReader interface {
    // 从 tracekit NDJSON 目录或 bridge 读取 [since, now) 的事件。
    Read(ctx context.Context, since, now time.Time) ([]tracekit.Event, error)
}
```

- 默认实现不依赖 SQLite：按文件名排序扫描 tracekit NDJSON segment，持久化游标 `{path, size, offset, line_no}`；每次只读游标之后的完整行，`tracekit.DecodeLine` 解码。segment 轮转后从新文件 0 开始；若文件变短（截断/替换）则从头重读，并用最近 5 分钟的 `(trace_id, span_id, time_ns)` 去重。
- 若配置启用 SQLite bridge，则用 `bridge.Open`/`Store.SyncDir` 的 offset 机制；Android agent 默认关闭。
- 适配器输出 `trace.events_total`、`trace.duration_us`，按事件名 Top-N 截断。

flow 适配：

```go
package collect

type FlowReader interface {
    Read(ctx context.Context) ([]FlowObservation, error)
}

type Sanitizer interface {
    Sanitize(peer string) (string, error) // 返回脱敏后的 peer label
}
```

nexus 的对接方式在 W-14 最终确定；本设计只要求它输出 `FlowObservation` 或等价 NDJSON，agent 不依赖 nexus 的内部包。

### 8.4 store 与 query

```go
package store

// Telemetry 由 ingest/query/rollup 使用。
type Telemetry interface {
    Ingest(ctx context.Context, b model.Batch) (IngestResult, error)
    Query(ctx context.Context, q query.Query) (query.Result, error)
    Rollup(ctx context.Context, now time.Time) error
    Retain(ctx context.Context, now time.Time) error
    Close() error
}

// RuleStore 由告警评估器/API 使用；与 Telemetry 可为同一实现。
type RuleStore interface {
    UpsertRule(ctx context.Context, r alert.Rule) error
    ListRules(ctx context.Context) ([]alert.Rule, error)
    LoadAlertState(ctx context.Context) ([]alert.State, error)
    SaveAlertTransitions(ctx context.Context, ts []alert.Transition) error
}

type IngestResult struct {
    Accepted   int
    Duplicates int
    Rejected   int
    Rejects    []protocol.Reject
}
```

```go
package query

type Query struct {
    NodeIDs []string
    Metric  string
    Dims    map[string]string
    From    time.Time
    To      time.Time
    Step    time.Duration
    Reduce  Reduce
    Limit   int
}

type Result struct {
    GeneratedAt time.Time
    From        time.Time
    To          time.Time
    Step        time.Duration
    Unit        string
    Approx      bool
    Series      []Series
}

type Series struct {
    Metric string
    Dims   map[string]string
    Kind   string
    Points []Point // T 毫秒
}

type Point struct {
    T int64
    V float64
}
```

### 8.5 alert 与 notify

```go
package alert

type Querier interface {
    Query(ctx context.Context, q query.Query) (query.Result, error)
}

type Evaluator interface {
    Eval(ctx context.Context, now time.Time) ([]Transition, error)
}

type State struct {
    Fingerprint  string
    RuleID       string
    GroupKey     string
    State        string
    ActiveSince  time.Time
    LastTrue     time.Time
    LastEval     time.Time
    LastValue    float64
    NotifiedState string
}

type Transition struct {
    Fingerprint string
    Rule        Rule
    From, To    string
    Value       float64
    At          time.Time
    Labels      map[string]string
    Annotations map[string]string
}

type Notifier interface {
    Notify(ctx context.Context, n Notification) error
}
```

### 8.6 api / server / view

```go
package api

type Server struct {
    Store  store.Telemetry
    Alerts AlertReader
    Rules  RuleReader
    Now    func() time.Time
}

func (s *Server) Handler() http.Handler
```

```go
package server

type Config struct {
    Listen   string
    TLS      TLSConfig
    Auth     AuthConfig
    Ingest   IngestConfig
    ReadOnly bool
}

func New(cfg Config, st store.Telemetry, web http.Handler) (*Server, error)
func (s *Server) Run(ctx context.Context) error // 优雅退出、超时、信号
```

```go
package view

type Publisher interface {
    Publish(ctx context.Context, out string, snap Snapshot) error
}

type Snapshot struct {
    GeneratedAt time.Time
    Mode        string // static
    Overview    json.RawMessage
    Nodes       json.RawMessage
    Alerts      json.RawMessage
}
```

### 8.7 config

JSON 配置（stdlib `encoding/json` + `DisallowUnknownFields`），env `FLOWEYE_*` 覆盖，flag 最高优先级：

```json
{
  "mode": "server",
  "data_dir": "/var/lib/floweye",
  "listen": "127.0.0.1:8080",
  "tls": {"cert_file": "", "key_file": ""},
  "auth": {"ingest_token": "", "read_token": ""},
  "storage": {
    "path": "/var/lib/floweye/floweye.db",
    "raw_retention": "72h",
    "rollup_1m_retention": "720h",
    "rollup_1h_retention": "17520h"
  },
  "agent": {
    "server_url": "https://floweye.example.com",
    "interval": "30s",
    "spool_dir": "/var/lib/floweye/spool",
    "spool_max_bytes": 268435456,
    "labels": {"region": "hk", "role": "edge"},
    "trace": {"dir": "/var/lib/tracekit", "top_n": 20},
    "flow": {"peer_mode": "prefix", "source": "nexus"}
  },
  "alert": {"enabled": true, "eval_interval": "30s"},
  "view": {"title": "floweye", "timezone": "local"}
}
```

校验：端口/路径必填、保留期递增（raw < 1m < 1h）、token 长度 ≥ 32（生产）、TLS 文件可读、`data_dir` 可写。secret 字段只从 env 读取时允许为空文件。

---

## 9. 关键裁决记录

| 编号 | 议题 | 裁决 | 被否方案 | 理由 |
|---|---|---|---|---|
| A-01 | 上报方式 | HTTP POST + gzip NDJSON | gRPC、MQ、裸 TCP | stdlib、可调试、够用 |
| A-02 | 幂等 | 批级 `batch_id` + sample 时间戳去重 | 每事件 UUID | 头部开销小；重试/重启都覆盖 |
| A-03 | 存储 | SQLite WAL + modernc 驱动 | 自研文件、嵌入式 KV、Postgres | 单机零运维、SQL 聚合、纯 Go |
| A-04 | 序列模型 | `series` 字典 + 窄表 samples | 宽表、每指标一表 | 灵活、索引小、易扩展 |
| A-05 | 计数器 | 落累计值，查询算 rate | 落增量 | 可重算、重启安全 |
| A-06 | 百分位 | rollup 时从原始点计算 | 对百分位再平均 | 避免统计错误 |
| A-07 | 告警评估 | 固定周期拉取查询 | 事件流实时 | 简单、可重放、易测试 |
| A-08 | 通知 | DB outbox + webhook | 同步发送、内存队列 | 崩溃不丢、可重试 |
| A-09 | 前端 | 静态资源 + Canvas，无框架 | React/Vue、图表库 | 无构建、无 CDN、离线可用 |
| A-10 | 时间 | wire/存储 ns，API ms | 全部 ns | JS 精度安全 |
| A-11 | 脱敏 | agent 侧前缀/哈希，端口分桶 | 服务端脱敏 | 原始数据不出节点 |
| A-12 | 长范围百分位 | 用 1h 的 p95 取 max，标记 approx | 精确重算 | 保留期外无原始点 |

---

## 10. 测试策略

### 10.1 分层

| 层 | 范围 | 工具/方法 | 门禁 |
|---|---|---|---|
| 单元 | model 校验、canonical dims、metric 解析、rate/reset、百分位、状态机、sanitizer | `testing` + 表驱动 + fake clock | 覆盖率 ≥ 70%（核心包 ≥ 80%） |
| 协议 | 编解码、未知字段、坏行、分片、gzip、批上限 | `httptest`、golden JSON | 所有错误码有测试 |
| 存储 | migration、幂等、WAL 并发、rollup、retention、备份 | 临时目录 SQLite、`-race` | schema v1 升级测试 |
| 集成 | agent → httptest server → store → query | 假 collector、临时 spool | 端到端值一致 |
| 告警 | pending/firing/resolved/no_data、For/Cooldown、重启恢复、outbox 重试 | 假查询 + 假时钟 + `httptest` webhook | 状态迁移全覆盖 |
| 视图 | API JSON 契约、静态资源、导出快照 | golden 文件、`go:embed` 校验 | 字段稳定性 |
| E2E | 编译二进制，启动 server+agent，注入合成数据，curl API，重启补传 | shell/Go test | W-15 必过 |
| 性能 | ingest 5k samples/s、查询 100 万行、内存/磁盘 | `go test -bench`、pprof | 回归阈值 ±20% |

### 10.2 必测清单

- **幂等**：同一批重放 3 次，行数不变；sample 重复时间戳保留首值。
- **乱序/缺口**：批乱序到达仍正确；缺批后补传不重复；`seq` 回绕/重启不破坏去重。
- **计数器重置**：模拟网卡重启（值变小），rate 不出现负值/尖峰。
- **时区/时钟**：agent 快/慢 5 分钟，数据仍可查询；`clock_bad` 标记正确。
- **空数据**：无样本时 API 返回空 series，不补 0；告警按 `NoData` 策略。
- **坏输入**：未知 type、超长行、非法 metric/dims、gzip 炸弹、超大 body，均不 panic、不拖垮进程。
- **tracekit 游标**：segment 轮转、文件截断/替换、重复扫描不重复计数；bridge 模式与 NDJSON 模式结果一致。
- **并发**：ingest 写入与 API 查询并发 10 分钟，无 `database is locked` 泄漏；WAL 可回收。
- **保留**：删除边界正确，rollup 不被误删；备份可打开并通过 `integrity_check`。
- **告警抖动**：阈值附近震荡，`For`/`Cooldown` 抑制符合预期；重启不重复通知。
- **静态导出**：导出目录可在无 server 情况下打开；manifest 最后写；移动端 375px 宽可用。

### 10.3 三平台 CI 矩阵

`AGENTS.md` 要求 windows/amd64 + android/arm64；Linux 作为开发和集成基线。CI 使用 GitHub Actions（W-02 建立）：

| Job | Runner | GOOS/GOARCH | 命令 | 说明 |
|---|---|---|---|---|
| `linux-test` | ubuntu-latest | linux/amd64 | `gofmt -l .`、`go vet ./...`、`go test -race ./...`、`go build ./...` | 主测试；集成/E2E；fuzz 30s |
| `linux-bench` | ubuntu-latest | linux/amd64 | `go test -run '^$' -bench . -benchtime=1x ./...` | 仅主干/nightly，防性能回归 |
| `windows-build-test` | windows-latest | windows/amd64 | `go vet ./...`、`go test ./...`、`go build ./...` | 路径/信号/文件 rename/权限用例；不要求 `-race` 全量 |
| `android-build` | ubuntu-latest | android/arm64 | `CGO_ENABLED=0 GOOS=android GOARCH=arm64 go build ./...`、`go vet ./...` | 必须通过；Android agent 不依赖 SQLite 运行时 |
| `termux-smoke` | 自托管/可选 | linux/arm64 | `scripts/termux-smoke.sh` | nightly；验证 SQLite/WAL 与 spool 路径 |
| `release` | ubuntu-latest | linux/amd64, linux/arm64, windows/amd64 | `go build` + `sha256sum` | 标签触发，产物附 `SHA256SUMS` |

交叉编译已验证（本机，2026-12-13）：

```
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build   # OK
CGO_ENABLED=0 GOOS=android GOARCH=arm64 go build   # OK
CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build   # OK
```

（以 `medivhc/tracekit/bridge` 作为 SQLite 依赖的探针包验证；W-02 在 floweye 自身 CI 复验。）

### 10.4 平台注意事项

- 路径：统一 `filepath`；Windows 盘符/UNC 由 `internal/platform` 处理；不允许硬编码 `/var/lib`。
- 文件替换：Windows 上 `os.Rename` 不能覆盖已存在文件/非空目录；导出与 spool 采用“先删/先备份再 rename”或版本目录。
- 信号：用 `os.Interrupt` + `signal.Notify`，不直接依赖 `syscall.SIGTERM` 数值；Windows 只保证 Ctrl+C。
- 权限：配置文件 0600、数据目录 0700；Android 使用应用私有目录/Termux `$HOME`。
- SQLite：数据目录必须可写且支持文件锁；Android 共享存储不可用，必须私有目录。
- 不引入 cgo；`go env CGO_ENABLED=0` 下所有构建必须通过。
- 时间：不依赖系统时区数据库做计算，内部全 UTC；展示层转换。

### 10.5 质量门禁

- `gofmt -l .` 为空；`go vet ./...` 通过；`go test ./...` 通过；主干 `-race` 通过。
- 依赖白名单测试：解析 `go.mod`，直接依赖只允许 stdlib、`medivhc/tracekit`、`modernc.org/sqlite`（见 §11.1）；出现其他直接依赖即失败。
- API/协议 golden 变更必须附设计说明；schema 变更必须递增 `user_version` 并提供 migration。
- 性能回归超过 20% 阻断合并（W-15 建立基线）。

---

## 11. D1–D3 复核

### 11.1 D1：Go + 仅 stdlib + tracekit 复用

**结论：原则成立，需一处明确修订。**

- stdlib 覆盖：HTTP/TLS、JSON、gzip、embed、crypto、SQL、日志、信号、测试，足够。
- tracekit 复用：agent 直接用 `tracekit.DecodeLine`/`ReadLine`（批量查询时 `Query`）读取 NDJSON；需要 SQL 索引时用 `tracekit/bridge`。不复制 tracekit 的解析/查询逻辑。
- 冲突点：SQLite 驱动不是 stdlib，tracekit 自身也依赖 `modernc.org/sqlite v1.34.5`。如果坚持“零非 stdlib 直接依赖”，只能自研存储或使用 tracekit bridge 的固定 events 表，前者质量差，后者不适合时序 schema。
- 修订：**D1 允许 `modernc.org/sqlite` 作为唯一例外**，理由：
  1. 纯 Go、`CGO_ENABLED=0`，已验证 windows/amd64 与 android/arm64 交叉编译；
  2. 版本与 tracekit 已使用的版本对齐，不新增供应链面；
  3. 只被 `internal/store/sqlite` 直接 import；agent 包不依赖它。单二进制包含 server 模式时会链接驱动（体积增加），但 agent 路径不打开数据库；W-02 可用 `agentonly` 构建标签裁剪。
- 若协调者不接受例外，备选是“server 用 tracekit bridge 的 events 表 + 另建 sidecar 文件存 samples”，但查询/汇总/保留都要重写，**不推荐**。
- 验收：`go.mod` 直接依赖白名单测试；`go list -deps` 确认 agent 包不包含 sqlite。

### 11.2 D2：SQLite + WAL 起步

**结论：成立，采纳，并补充边界。**

- 单 VPS、单写者、读多写少，SQLite/WAL 匹配。
- 已给出 schema、索引、单写队列、rollup、retention、备份、WAL checkpoint 方案。
- 风险：
  - 写入放大/长事务：用批事务 + 有界队列 + `busy_timeout` 控制；
  - WAL 膨胀：定期 checkpoint；长查询限时；
  - Android：agent 不需要 SQLite；server 模式不承诺 Android；
  - 容量：默认保留期按 §1.3；提供 `status` 页面展示 DB/WAL/行数，超阈值提示。
- 若未来节点数/序列数超出单机，迁移路径是保留 schema 语义、换 PostgreSQL/Timescale；本期不做。

### 11.3 D3：视图纯静态 + JSON（可发布到锚点 page-dir）

**结论：成立，采纳，并明确两种模式。**

- 实时模式：server 提供静态资源 + JSON API；浏览器轮询；页面本身仍是纯静态文件，无服务端模板。
- 导出模式：`floweye export` 生成只读快照，可直接放静态托管/锚点 page-dir；无 API、无实时告警。
- 约束：无 CDN、无外部字体/脚本；CSP 禁止内联；资源带 hash 便于缓存；manifest 最后写保证一致性。
- 限制：静态快照的告警状态是冻结的；需要实时告警必须用 server 模式。此限制写入 `README`/`PLATFORMS.md`。
- 建议总览 D3 措辞补充“实时模式=静态资源+JSON API；导出模式=快照”，避免“纯静态”被误解为不能有 API。

### 11.4 D1–D3 对总览的变更建议

| 决策 | 原措辞 | 建议措辞 |
|---|---|---|
| D1 | Go+仅 stdlib+tracekit 复用 | Go + stdlib + tracekit；唯一非 stdlib 直接依赖为 `modernc.org/sqlite`（纯 Go，与 tracekit 同版本） |
| D2 | 存储 SQLite+WAL 起步 | 不变；补充单写者、rollup/retention、备份 |
| D3 | 视图纯静态+JSON（可发布到锚点 page-dir） | 静态资源 + JSON API 实时模式；`export` 生成 page-dir 快照 |

---

## 12. 里程碑映射

| 工作项 | 交付 | 依赖本设计章节 |
|---|---|---|
| W-02 骨架 | 目录/包、config、model、protocol、server health、CI 矩阵、PLATFORMS.md | §2、§4、§8、§10 |
| W-10 节点 agent | tracekit/flow/接口采集、spool、sender、状态文件 | §3、§4、§8.3 |
| W-11 聚合服务 | SQLite schema、ingest、query、rollup、retention、备份 | §5、§8.4 |
| W-12 Web 视图 | 总览/节点/告警页面、Canvas 图表、API、导出 | §7、§8.6 |
| W-13 告警规则 | 规则模型、评估状态机、webhook outbox | §6、§8.5 |
| W-14 nexus 发布对接 | flow 源适配、脱敏配置、联调 | §3.4 |
| W-15 e2e+性能 | 双进程 E2E、5k samples/s、查询基准、三平台验收 | §10 |

---

## 13. 风险与开放问题

| 风险/问题 | 影响 | 处理 |
|---|---|---|
| nexus flow 的实际输出格式未定 | W-14 可能改适配器 | 本设计只锁定 `FlowObservation` 接口；W-14 用 fixture 先行 |
| tracekit 版本/模块路径（`medivhc/tracekit` vs GitHub URL） | 构建失败 | go.mod 用 `replace medivhc/tracekit => github.com/medivhc/tracekit v0.4.0`；W-02 固化 |
| Android 上 SQLite 运行时未验证 | server 模式不可用 | agent 不需要 SQLite；Termux smoke 验证；必要时 build tag 禁用 server |
| 时钟漂移/恶意时间戳 | 图表错位/告警误判 | 偏移检测 + `clock_bad` + 未来时间上限（> now+5m 拒绝） |
| 基数爆炸（flow peer/trace event） | 存储膨胀 | agent 聚合 + Top-N + 每节点/每指标上限；server 拒绝超限 series |
| 单机 SQLite 写瓶颈 | 高峰丢批 | 有界队列 + 503 + agent spool；W-15 压测 |
| 公开 IP 脱敏策略 | 隐私/合规 | 默认 `prefix`；生产禁止 `raw`；配置审查 |
| 静态导出的告警是快照 | 误以为实时 | UI 显示 `generated_at` 与“static snapshot”标识 |
| 通知 webhook 对端不可用 | 告警延迟 | outbox 重试 + dead 标记 + status 页面展示积压 |
| 备份/恢复未演练 | 数据丢失 | W-11 提供 `backup`/`restore` 命令与演练脚本 |

---

## 14. 验收清单（W-01）

- [x] 模块划分与包依赖方向明确（§2.3）。
- [x] 采集协议：传输、认证、批格式、幂等、重试、时钟、安全（§4）。
- [x] 时序存储：schema、索引、写入、rollup、retention、备份、查询降采样（§5）。
- [x] 告警：规则模型、状态机、通知 outbox、内置模板（§6）。
- [x] 视图：页面、API、静态导出、CSP/移动端（§7）。
- [x] Go 接口草案：model/protocol/agent/store/query/alert/api/config（§8）。
- [x] 关键算法/协议裁决记录（§9）。
- [x] 测试策略含三平台 CI 矩阵 windows/amd64 + android/arm64（§10）。
- [x] D1–D3 复核与修订建议（§11）。
- [x] 里程碑映射（§12）与风险清单（§13）。

**结论**：本文可作为 W-02 骨架依据。W-02 首先落地 §2.3 包结构、§8 接口、§5.2 schema 与 §10.3 CI；后续工作项按 §12 推进。
