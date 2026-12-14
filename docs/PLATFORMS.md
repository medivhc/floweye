# floweye 平台矩阵（W-02 骨架）

| 平台 | build | vet | test | 运行说明 |
|---|---|---|---|---|
| linux/amd64 | ✅ | ✅ | ✅ | 开发与集成基线 |
| windows/amd64 | 交叉编译 | — | — | 纯 Go、`CGO_ENABLED=0`；路径/信号差异后续 W-10 适配 |
| android/arm64 | 交叉编译 | — | — | Termux 仅 agent；server 模式不承诺 |

## 构建命令

```bash
CGO_ENABLED=0 go build ./...
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./cmd/floweye
GOOS=android GOARCH=arm64 CGO_ENABLED=0 go build ./cmd/floweye
```

依赖约束：直接依赖仅 stdlib + `medivhc/tracekit`；SQLite 驱动在 server 存储模块引入（W-10），agent 路径不打开数据库。
