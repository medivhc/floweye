# floweye
**全网流量观测器（Go 单二进制）。** 各节点 tracekit 数据 + nexus flow 脱敏观测事件汇聚，实时带宽/延迟/丢包视图——全网排障利器。
目标：agent 收集→VPS 聚合→Web/移动端视图；告警规则（丢包/延迟/带宽异常）；PLATFORMS.md 三平台。

## W-02 骨架 quickstart

```bash
# 单机演示（agent+server 同进程）
PLTN_ADDR=127.0.0.1:8090 PLTN_DATA_DIR=./data go run ./cmd/floweye

curl -s localhost:8090/healthz
# {"ok":true,"status":"ok","uptime":...,"version":"0.2.0-skeleton"}

curl -s localhost:8090/metrics | grep -E 'floweye_(up|requests_total|errors_total|latency_ms_p99|trace_events_total)'
```

I2 组合接口：

| 接口 | 说明 |
|---|---|
| `GET /healthz` | `{ok,status,uptime,version}` |
| `GET /metrics` | Prometheus 文本：`floweye_up`、`floweye_requests_total`、`floweye_errors_total`、`floweye_latency_ms_p99`、`floweye_trace_events_total`、`floweye_trace_ring_events` |
| `POST /v1/trace` | tracekit NDJSON 批量接入（`Content-Type: application/x-ndjson`），返回 `{"accepted":N}` |
| `GET /v1/trace/tail?limit=20` | 最近接入的 tracekit 事件（JSON 数组） |
| `GET /version` | 版本/模式 |

环境变量统一 `PLTN_` 前缀：`PLTN_MODE`、`PLTN_ADDR`、`PLTN_DATA_DIR`、`PLTN_TRACE_DIR`、`PLTN_TOKEN`、`PLTN_READ_TIMEOUT`。
