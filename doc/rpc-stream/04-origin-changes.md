# 04 — Origin 框架修改清单

本文列出流式 RPC 在 **Origin 框架本体**（`costall/costbox/lib/origin`）中的改动。**当前状态：已实现**（2026-07）。

业务应用迁移见 `cow-go/doc/rpc-stream/migration.md`。

## 1. 改动范围总览

```
costall/costbox/lib/origin/
├── rpc/          ★ 核心，绝大部分改动（已完成）
├── event/        ★ ServiceRpcStreamFrameEvent（已完成）
├── service/      ★ PushStreamFrame / TryPushStreamFrame（已完成）
├── concurrent/   ○ 不改
├── cluster/      ○ 不改
├── network/      ○ 不改
└── node/         ○ 不改
```

## 2. P0 — 本进程 Stream RPC MVP（已完成）

| # | 文件 | 改动性质 | 说明 |
|---|------|----------|------|
| 1 | `rpc/protorpc.proto` | 扩展 | `RpcFrameType`；request/response 增加 `FrameType`、`StreamId`、`ChunkIndex`、`Final` |
| 2 | `rpc/protorpc.pb.go` | **生成** | `gen_protorpc.ps1`，勿手改 |
| 3 | `rpc/gen_protorpc.ps1` | 脚本 | 向上查找 `.tools/protoc-3.11.4` 并生成 pb |
| 4 | `rpc/processor.go` | 接口 | `MakeStreamRequest` / `MakeStreamResponse` |
| 5 | `rpc/pbprocessor.go` | 实现 | PB stream 序列化 |
| 6 | `rpc/jsonprocessor.go` | 实现 | JSON `StreamEnvelope` 路径 |
| 7 | `rpc/stream_call.go` | **新文件** | `StreamCall`、对象池、`lastChunkIndex`、`openAcked` |
| 8 | `rpc/stream_frame.go` | **新文件** | 帧类型别名、错误码、`StreamEnvelope` |
| 9 | `rpc/callset.go` | 状态 | `pendingStreams`；断连清理；委托 `StreamCallTimer` |
| 10 | `rpc/stream_handler.go` | **新文件** | `handleStreamRpcOpen`、帧投递、滑动续期 |
| 11 | `rpc/stream_responder.go` | **新文件** | `StreamResponder`、服务端背压槽 |
| 12 | `rpc/stream_registry.go` | **新文件** | session 表、`releaseServerSendSlot` |
| 13 | `rpc/stream_backpressure.go` | **新文件** | `pushStreamFrame`、调用方背压 |
| 14 | `rpc/stream_open_ack.go` | **新文件** | `writeStreamOpenAck`、`markStreamOpenAcked` |
| 15 | `rpc/lserver.go` | 服务端 | OPEN/CANCEL/ACK 路由、`writeStreamErrorPacket` |
| 16 | `rpc/lclient.go` | 本机客户端 | `beginStream` |
| 17 | `rpc/stream_client.go` | **新文件** | `processStreamResponse`、`sendStreamAck` |
| 18 | `rpc/stream_cancel.go` | **新文件** | `cancelStreamSession`、`notifyStreamTerminal` |
| 19 | `rpc/rpctimer.go` | 扩展 | `StreamCallTimer`、`RunStreamTimeoutWatcher` |
| 20 | `event/eventtype.go` | 事件 | `ServiceRpcStreamFrameEvent = -15` |
| 21 | `service/service.go` | 投递 | `PushStreamFrame` / `TryPushStreamFrame` |

> 无独立 `PBRpcStreamFrame` message；stream 复用 unary 的 request/response，用 `FrameType` 区分。

## 3. P1 — 跨节点（已完成）

| # | 文件 | 说明 |
|---|------|------|
| 22 | `rpc/stream_transport.go` | `marshalStreamResponsePacket` |
| 23 | `rpc/server.go` | TCP `writePacket` |
| 24 | `rpc/rclient.go` | TCP 收帧 |
| 25 | `rpc/natsserver.go` | NATS 写帧 |
| 26 | `rpc/natsclient.go` | NATS 收帧 |

集成测试：`stream_cross_tcp_test.go`、`stream_cross_nats_test.go`。

## 4. P2 — 生产加固（已完成）

| # | 文件 | 内容 |
|---|------|------|
| 27 | `rpc/callset.go` + `rpctimer.go` | 滑动超时 `TouchPendingStream` |
| 28 | `rpc/stream_call.go` | ChunkIndex → `ErrStreamOutOfOrder` |
| 29 | `rpc/stream_client.go` | 调用方背压失败 → cancel |
| 30 | `rpc/lserver.go` | 非法帧 → `STREAM_ERROR` |
| 31 | `rpc/protorpc.proto` | `FRAME_STREAM_ACK = 7` |
| 32 | `rpc/stream_responder.go` | 服务端 `Send` 背压 + ACK 释放 |
| 33 | `rpc/stream_open_ack.go` | OPEN ack 响应帧 |

## 5. 明确不改的文件

| 路径 | 原因 |
|------|------|
| `concurrent/*.go` | Worker 池供业务 `AsyncDo` 使用 |
| `network/*.go` | length-prefixed TCP 不变 |
| `rpc/compressor.go` | 复用现有压缩 |
| `rpc/messagequeue.*` | 与 stream RPC 分离 |
| `cluster/*` / `node/*` | 路由与节点管理不变 |
| `sysservice/**` | 系统服务无需为通用 stream 修改 |

## 6. 各模块职责摘要

### 6.1 协议：`protorpc.proto` / `protorpc.pb.go`

| 帧 | 值 | 用途 |
|----|-----|------|
| `FRAME_STREAM_OPEN` | 2 | 请求开流；响应为 ack |
| `FRAME_STREAM_CHUNK` | 3 | 数据块 |
| `FRAME_STREAM_CLOSE` | 4 | 正常关闭 |
| `FRAME_STREAM_CANCEL` | 5 | 客户端取消 |
| `FRAME_STREAM_ERROR` | 6 | 错误终态 |
| `FRAME_STREAM_ACK` | 7 | 客户端确认消费（释放服务端 Send 槽） |

### 6.2 OPEN ack（`stream_open_ack.go` + `stream_handler.go`）

1. 客户端 `STREAM_OPEN` 请求。
2. 服务端 `attachServer` → **`writeStreamOpenAck`（handler 调用前）**。
3. 客户端 `processStreamResponse` 收到响应型 `FRAME_STREAM_OPEN` → `markStreamOpenAcked`。
4. 之后方可处理 `STREAM_CHUNK`。

### 6.3 背压（`stream_backpressure.go` + `stream_responder.go`）

| 路径 | 获取 | 释放 |
|------|------|------|
| 调用方 | `pushStreamFrame` | `releaseOutboundSlot` @ 主 goroutine |
| 服务端 Send | `serverStreamResponder.Send` | 本机：联动释放；跨节点：`STREAM_ACK` |

### 6.4 滑动超时（`rpctimer.go`）

```go
type StreamCallTimer struct { heap CallTimerHeap }

func RunStreamTimeoutWatcher(st *StreamCallTimer, interval, maxBatch, onTimeout)
```

`callset.Init` 启动 watcher；`TouchPendingStream` 在 OPEN ack / CHUNK 后续期。

### 6.5 公开 API

`AsyncStreamCall`、`StreamCall`、`StreamCallWithTimeout`、`CancelStream`、`StreamResponder`。

## 7. 测试覆盖（`rpc/*_test.go`）

| 文件 | 覆盖 |
|------|------|
| `stream_integration_test.go` | 本机 echo |
| `stream_open_ack_test.go` | OPEN ack 后收 chunk |
| `stream_server_backpressure_test.go` | 服务端 Send 槽 |
| `stream_cancel_*_test.go` | Cancel 终态 |
| `stream_callset_test.go` | 超时、断连、Touch |
| `stream_chunk_index_test.go` | ChunkIndex 乱序 |
| `stream_cross_tcp_test.go` / `stream_cross_nats_test.go` | 跨节点 |
| `stream_compat_test.go` | `STREAM_ERROR` |
| `stream_backpressure_*_test.go` | 调用方背压 |

```bash
cd costall/costbox/lib/origin
go test ./rpc/... -count=1 -timeout 120s
```

## 8. 文件依赖关系

```
protorpc.proto ──gen_protorpc.ps1──► protorpc.pb.go
    ↓
processor.go ← pbprocessor.go / jsonprocessor.go
    ↓
stream_call.go / stream_frame.go / stream_open_ack.go
    ↓
rpctimer.go (StreamCallTimer) ← callset.go
    ↓
stream_handler.go ← stream_responder.go / stream_registry.go / stream_backpressure.go
    ↓
stream_cancel.go
    ↓
lserver.go / lclient.go / stream_client.go
    ↓
stream_transport.go → server.go / rclient.go / nats*.go
    ↓
eventtype.go / service.go
```

## 9. 兼容性要点

1. 首字节 `(processorType & 0x7f)` 不变；`FrameType` 区分 unary / stream。
2. `Call` / `AsyncCall` / `Go` 与流式路径独立，零回归。
3. 新服务端对非法 stream 帧回 `STREAM_ERROR`。
4. **全节点升级**：旧节点不识别的 `STREAM_ACK` / OPEN ack 语义可能导致流异常；生产环境应统一 Origin 版本。

## 10. 已实现扩展能力

| 项 | 实现位置 |
|----|----------|
| OPEN ack 响应帧 | `writeStreamOpenAck`，handler **之前**发送 |
| 服务端 Send 背压 | `serverStreamResponder.acquireOutboundSlot` |
| 跨节点 ACK 释槽 | `sendStreamAck` / `lserver` 处理 `FRAME_STREAM_ACK` |
| 滑动超时模块 | `rpctimer.StreamCallTimer` + `RunStreamTimeoutWatcher` |

## 11. 协议代码生成

**不要手改** `protorpc.pb.go`。流程：

### 前置（一次性）

1. 安装 `protoc` 3.11.4 → 仓库根目录 `.tools/protoc-3.11.4/bin/protoc.exe`
2. 安装插件：

```powershell
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.31.0
```

### 生成

```powershell
powershell -ExecutionPolicy Bypass -File costall/costbox/lib/origin/rpc/gen_protorpc.ps1
```

脚本从 `rpc/` 目录向上查找 `.tools/protoc-3.11.4`，执行：

```text
protoc --go_out=. --go_opt=paths=source_relative protorpc.proto
```

### 变更检查清单

1. 修改 `protorpc.proto`
2. 运行 `gen_protorpc.ps1`
3. 更新本文档与 `02-stream-rpc-design.md` 中的帧表
4. `go test ./rpc/...`
