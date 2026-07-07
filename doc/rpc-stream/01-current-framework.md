# 01 — 现有 RPC 框架能力盘点

## 1. 核心模型

Origin RPC 位于 `rpc/`，是典型的 **单请求 - 单响应** 模型。

### 1.1 协议（`protorpc.proto`，流式扩展前）

```protobuf
message PBRpcRequestData {
  uint64 Seq           = 1;
  uint32 RpcMethodId   = 2;
  string ServiceMethod = 3;
  bool   NoReply       = 4;
  bytes  InParam       = 5;
}

message PBRpcResponseData {
  uint64 Seq   = 1;
  string Error = 2;
  bytes  Reply = 3;
}
```

- **Seq** 与 `CallSet.pending` 一一对应，收到响应后即从 pending 移除。
- 序列化：JSON（`JsonProcessor`）或 Protobuf（`PBProcessor`）。
- 传输：本进程（`LClient`）、TCP（`RClient`/`Server`）、NATS 跨节点（`NatsClient`/`NatsServer`）。

流式扩展后的字段见 [02-stream-rpc-design.md](./02-stream-rpc-design.md)。

### 1.2 Service 执行模型

每个 Service 在**单 goroutine 事件循环**中处理 RPC（`service/service.go` → `run()`）：

```
select {
  case ev := <-chanEvent:
    case ServiceRpcRequestEvent  → HandlerRpcRequest（同步）
    case ServiceRpcResponseEvent → HandlerRpcResponseCB
    case ServiceRpcStreamFrameEvent → HandlerRpcStreamFrameCB
  case cb := <-concurrentCBChannel → DoCallback
  ...
}
```

RPC handler 与 AsyncCall / AsyncStreamCall 回调均在**主 goroutine** 执行。应用层约定：

- 仅 RPC 回调触达的状态**不需要** `sync.Mutex`。
- 后台 goroutine **不得**直接读写 Service 共享状态，应通过 AsyncCall / PushEvent 回投主 goroutine。

## 2. 已有调用模式

| 模式 | API | 语义 |
|------|-----|------|
| 同步 | `Call` / `CallWithTimeout` | 阻塞至返回 |
| 异步 | `AsyncCall` / `AsyncCallWithTimeout` | `func(*T, error)` 回调 |
| 单向 | `Go` / `CastGo` | `NoReply=true`，无返回 |
| 原始 | `RegRawRpc` | 裸 `[]byte` |

### 2.1 RPC 方法签名（`rpchandler.go` → `suitableMethods`）

**标准 unary：**

```go
func (s *XxxService) RPC_Method(req *Req, res *Res) error
```

**带 RequestHandler（框架支持，项目内较少使用）：**

```go
func (s *XxxService) RPC_Method(responder rpc.RequestHandler, req *Req)
```

- `RequestHandler = func(Returns interface{}, Err RpcError)`
- 传输层 `lserver.go` 中 `requestHandle` 每次调用写回**同一 Seq** 的响应。
- 客户端 `processRpcResponse` 收到**第一个**响应即 `RemovePending(seq)`。
- **端到端不支持多帧流式**，即使服务端多次调用 `responder`。

**流式（已实现）：**

```go
func (s *XxxService) RPC_StreamMethod(stream rpc.StreamResponder, req *Req) error
```

见 [02-stream-rpc-design.md](./02-stream-rpc-design.md)。

## 3. 扩展前的半流式能力

| 能力 | 状态 |
|------|------|
| `RequestHandler` 多次回调 | 框架有反射注册，传输层未支持多帧 |
| MessageQueue Subscribe | pub/sub + 多次 RPC 回调，非 stream session |
| `NoReply` + `Go` | 单向，无返回流 |

## 4. 核心局限（扩展前）

1. **Seq 1:1 响应**：无法在同一调用上接收多个 chunk。
2. **Handler 同步阻塞**：长时间 RPC 占用主事件循环。
3. **无 Stream API**：无 `StreamCall` / `StreamResponder` / `CancelStream`。

以上第 1、3 项已由流式 RPC 扩展解决；第 2 项需应用层保证 handler 立即返回（见 02 §6）。

## 5. 与 MessageQueue 的边界

MessageQueue（`sysservice/messagequeueservice/`）提供 Subscribe + 多次 `CallNodeWithTimeout` 推送，适用于**持久化事件总线**；不替代**低延迟、强关联的请求-响应式流**。

## 6. 流式 RPC 扩展（已实现）

自 2026-07 起，Origin 提供完整流式 RPC 框架能力，包括：

- `AsyncStreamCall` / `StreamCall` / `CancelStream`
- `STREAM_OPEN` ack、双向背压（`STREAM_ACK`）
- 跨节点 TCP / NATS

设计细节见 [02-stream-rpc-design.md](./02-stream-rpc-design.md)；文件清单见 [04-origin-changes.md](./04-origin-changes.md)。
