# 02 — 流式 RPC 框架设计

## 1. 需求

| 类型 | 说明 |
|------|------|
| Server Streaming | 一次请求，多次响应 chunk |
| 同步消费 | 调用方阻塞，逐块读取 |
| 异步消费 | `onChunk` 回调，与现有 `AsyncCall` 一致 |
| 跨节点 | NATS/TCP 与本地调用语义一致 |
| 生命周期 | 取消、超时、错误传播、背压 |

## 2. 协议扩展（`protorpc.proto`）

在现有 unary message 上扩展字段，**无独立 stream message**：

```protobuf
enum RpcFrameType {
  FRAME_UNARY_REQUEST  = 0;
  FRAME_UNARY_RESPONSE = 1;
  FRAME_STREAM_OPEN    = 2;
  FRAME_STREAM_CHUNK   = 3;
  FRAME_STREAM_CLOSE   = 4;
  FRAME_STREAM_CANCEL  = 5;
  FRAME_STREAM_ERROR   = 6;
  FRAME_STREAM_ACK     = 7;   // 客户端 → 服务端，释放服务端 Send 背压槽
}

message PBRpcRequestData {
  // ... 原有 Seq / ServiceMethod / InParam ...
  RpcFrameType FrameType = 6;
  uint64 StreamId       = 7;
}

message PBRpcResponseData {
  // ... 原有 Seq / Error / Reply ...
  RpcFrameType FrameType = 4;
  uint64 StreamId    = 5;
  uint32 ChunkIndex  = 6;
  bool   Final       = 7;
}
```

JSON 路径使用 `StreamEnvelope`（`rpc/stream_frame.go`）。

`protorpc.pb.go` 由 `rpc/gen_protorpc.ps1` 生成，**禁止手改**。

### 2.1 帧语义

| 帧 | 方向 | 说明 |
|----|------|------|
| `STREAM_OPEN` | 请求 | 客户端发起流；携带 `StreamId` + 方法参数 |
| `STREAM_OPEN` | 响应 | **ack**：服务端注册 session 后、调用 handler **之前**回写，表示可收 CHUNK |
| `STREAM_CHUNK` | 响应 | 数据块；`ChunkIndex` 从 1 递增 |
| `STREAM_CLOSE` / `STREAM_ERROR` | 响应 | 终态；`Final=true` |
| `STREAM_CANCEL` | 请求 | 客户端取消 |
| `STREAM_ACK` | 请求 | 客户端消费完一块后通知服务端释放 Send 槽（跨节点） |

设计要点：

- **StreamId** 独立于 Seq：`pendingStreams` 与 `pending` 分开管理。
- **ChunkIndex** 单调递增，乱序返回 `ErrStreamOutOfOrder`。
- 未收到 OPEN ack 前收到 `STREAM_CHUNK` → `ErrStreamUnsupported` 终态。

### 2.2 OPEN 握手时序

```
Client                          Server
  │── STREAM_OPEN (req) ────────►│ 注册 session
  │◄── STREAM_OPEN (resp, ack) ─│ writeStreamOpenAck（handler 之前）
  │                               │ RPC_XxxStream(handler 立即 return)
  │◄── STREAM_CHUNK ──────────────│ Send
  │── STREAM_ACK ────────────────►│ releaseServerSendSlot（跨节点）
  │◄── STREAM_CLOSE ─────────────│ Close
```

本机（LClient）：ack 经 `deliverStreamOpenAck` 标记 `openAcked`；ACK 由 `releaseOutboundSlot` 直接释放服务端槽，不发网络帧。

## 3. 客户端状态机

```
StreamCall ──► OPENING ──► STREAMING ──► CLOSED
                  │            ▲
                  └── OPEN ack（响应帧 FRAME_STREAM_OPEN）┘
            cancel / timeout / error ──► CLOSED
```

`CallSet` 扩展：

```go
pending        map[uint64]*Call        // unary
pendingStreams map[uint64]*StreamCall  // stream
```

滑动超时：`rpctimer.StreamCallTimer` + `TouchPendingStream`；每收到 OPEN ack 或非终态 CHUNK 后续期。

## 4. 背压模型

两侧独立 outbound 槽，默认上限 `StreamBackpressureLimit`（32）。

| 侧 | 获取槽 | 释放槽 |
|----|--------|--------|
| **调用方** | `pushStreamFrame` → `acquireOutboundSlot` | `HandlerRpcStreamFrameCB` 消费后 `releaseOutboundSlot` |
| **服务端** | `serverStreamResponder.Send` → `acquireOutboundSlot` | 本机：调用方 `releaseOutboundSlot` 联动；跨节点：客户端发 `STREAM_ACK` |

满槽返回 `ErrStreamBackpressure`。调用方背压失败会 `cancelStreamSession`；服务端 `Send` 应重试或降采样（业务层决策）。

## 5. API

### 5.1 服务端 Handler

```go
func (s *EchoService) RPC_EchoStream(stream rpc.StreamResponder, req *EchoReq) error {
    // 校验、注册 session、投递异步工作
    // 立即 return — 不阻塞事件循环
    return nil
}
```

```go
type StreamResponder interface {
    StreamID() uint64
    Send(chunk interface{}) error   // 满则 ErrStreamBackpressure
    Close(err error) error
    Context() context.Context       // 客户端 CANCEL 传播
}
```

注册约束（`suitableMethods`）：

- 签名：`RPC_Xxx(stream rpc.StreamResponder, req *Req) error`
- 无 `outParam`（响应经 `Send` 多次写出）
- 必须在 stream 上 `Close` 或由框架 cancel 终态

### 5.2 调用方

```go
// 异步
func (s *Service) AsyncStreamCall(
    serviceMethod string,
    req interface{},
    onChunk func(chunk interface{}, err error),
) (rpc.CancelStream, error)

// 同步
func (s *Service) StreamCall(
    serviceMethod string,
    req interface{},
) (<-chan rpc.StreamResult, rpc.CancelStream, error)
```

与 unary 对照：

| Unary | Streaming |
|-------|-----------|
| `Call` | `StreamCall` |
| `AsyncCall` | `AsyncStreamCall` |
| `AsyncCallWithTimeout` + `CancelRpc` | `StreamCallWithTimeout` + `CancelStream` |
| `Go` | 不适用（流必须有 close） |

## 6. 传输与跨节点

### 6.1 本进程（LClient）

```
Caller Service                Callee Service
     │── STREAM_OPEN ─────────►│ handleStreamRpcOpen
     │◄── STREAM_OPEN ack ─────│ writeStreamOpenAck
     │◄── STREAM_CHUNK ────────│ Send → deliverLocal → pushStreamFrame
     │◄── STREAM_CLOSE ────────│ Close
```

Chunk 经 `Service.PushStreamFrame` → `HandlerRpcStreamFrameCB` 投递到**调用方主 goroutine**。

### 6.2 TCP / NATS

- 复用现有连接；`writePacket([]byte) error` 写帧，错误向上返回给 `Send`。
- 客户端 `pushStreamFrame` 背压满 → `cancelStreamSession(ErrStreamBackpressure)`。
- 无 session / 非法帧 → 服务端 `STREAM_ERROR`。

### 6.3 取消

```
CancelStream()
  → STREAM_CANCEL
  → cancelStreamSession → notifyStreamTerminal（final 帧）
  → 服务端 context.Done()
```

## 7. 同步 vs 异步语义

**`AsyncStreamCall`：** 调用立即返回；每个 chunk 在**调用方主 goroutine** 执行 `onChunk`。

**`StreamCall`：** 调用方阻塞在 `for r := range resultCh`；终态为 `io.EOF` 或 error。

## 8. Handler 约束（框架反模式）

```go
// ❌ 错误：handler 内长时间阻塞或同步等待 Send 被消费
func (s *EchoService) RPC_EchoStream(stream rpc.StreamResponder, req *Req) error {
    for _, chunk := range slowGenerate(req) {
        _ = stream.Send(chunk) // 若主循环被占满，可能死锁
    }
    return stream.Close(nil)
}
```

框架要求：

1. Handler **立即 return**；阻塞 I/O 放在业务 Worker（`concurrent.AsyncDo`）。
2. Worker 通过 `PushEvent` / 非阻塞通道把 chunk 回投主 goroutine，再由主 goroutine 调用 `stream.Send`。
3. **禁止** Worker 持有应用层 session 锁的同时等待主 goroutine 处理 `Send`。

具体业务分层模式见应用文档：`cow-go/doc/rpc-stream/worker-io.md`。

## 9. 方案对比

| 方案 | 评价 |
|------|------|
| 复用 `RequestHandler` 多次 callback | 语义与 unary 混淆，未采用 |
| **StreamResponder + Stream Session 帧** | 已实现 |
| MessageQueue 硬凑 | 仅适合持久化 pub/sub |
| 进程内 `GetService()` 直调 | 非框架 RPC，无法跨节点 |

## 10. 兼容性

- 首字节 `(processorType & 0x7f)` 不变；用 `FrameType` 区分 unary / stream。
- unary 代码路径独立，零回归。
- 新服务端对无 session / 非法 stream 帧回 `STREAM_ERROR`；**全节点需升级**到含 `STREAM_ACK` / OPEN ack 的版本。

## 11. 实现索引

文件清单、protoc 生成与测试见 [04-origin-changes.md](./04-origin-changes.md)。
