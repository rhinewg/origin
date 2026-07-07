# Origin 流式 RPC 文档

本目录描述 Origin 框架**服务间流式 RPC**（含同步 / 异步）的设计与实现。

## 背景

现有 Origin RPC 为**单请求 - 单响应**（`Seq` 1:1 映射）。流式 RPC 在同一协议栈上扩展 Stream Session 帧，支持多次 chunk 响应与跨节点传输。

## 实现状态

| 能力 | 状态 |
|------|------|
| 协议帧 OPEN / CHUNK / CLOSE / CANCEL / ERROR / ACK | 已实现 |
| `STREAM_OPEN` 独立 ack（响应帧） | 已实现 |
| `AsyncStreamCall` / `StreamCall` | 已实现 |
| 调用方 + 服务端双向背压 | 已实现 |
| `CancelStream` 终态通知 | 已实现 |
| 滑动超时（`StreamCallTimer` per-chunk 续期） | 已实现 |
| ChunkIndex 乱序检测 | 已实现 |
| TCP / NATS 跨节点 | 已实现 + 集成测试 |
| 旧节点 / 非法帧 `STREAM_ERROR` | 已实现（服务端） |

## 文档索引

| 文档 | 内容 |
|------|------|
| [01-current-framework.md](./01-current-framework.md) | 现有 unary RPC 能力盘点与局限 |
| [02-stream-rpc-design.md](./02-stream-rpc-design.md) | 协议、OPEN 握手、背压、API、传输语义 |
| [04-origin-changes.md](./04-origin-changes.md) | 框架文件清单、protoc 生成、测试覆盖 |

## 设计原则

1. **增量扩展**：在现有 unary 协议上增加 Stream Session 帧，不引入 gRPC 平行栈。
2. **Handler 立即返回**：流式 RPC handler 不得长时间阻塞 Service 主事件循环。
3. **双向背压**：调用方 `pushStreamFrame` 与服务端 `Send` 均有 outbound 槽；跨节点用 `STREAM_ACK` 释放服务端槽。
4. **终态必达**：`CancelStream`、超时、断连均向调用方投递 final 帧。

## 相关代码

- RPC 核心：`../../rpc/`
- 协议生成：`../../rpc/gen_protorpc.ps1`（见 [04-origin-changes.md §11](./04-origin-changes.md#11-协议代码生成)）
- Service 事件循环：`../../service/service.go`
- 并发 Worker 池：`../../concurrent/`（供业务 Service 在 OnStart 打开）

## 业务应用

如何将流式 RPC 用于 Agent、Bridge 等属于**应用层**设计，不在本目录维护：

`cow-go/doc/rpc-stream/README.md`
