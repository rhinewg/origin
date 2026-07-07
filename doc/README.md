# Origin 文档

## RPC 流式扩展

服务间流式 RPC（同步 / 异步）的框架设计与实现：

**[doc/rpc-stream/README.md](./rpc-stream/README.md)**

| 章节 | 文件 |
|------|------|
| 现状盘点 | [01-current-framework.md](./rpc-stream/01-current-framework.md) |
| 流式 RPC 设计 | [02-stream-rpc-design.md](./rpc-stream/02-stream-rpc-design.md) |
| 框架修改清单 | [04-origin-changes.md](./rpc-stream/04-origin-changes.md) |

修改 `rpc/protorpc.proto` 后，在 `rpc/` 目录执行 `gen_protorpc.ps1` 重新生成 `protorpc.pb.go`（勿手改 pb 文件）。详见 [04-origin-changes.md §11](./rpc-stream/04-origin-changes.md#11-协议代码生成)。

业务应用层（cow-go AgentService 迁移、Worker I/O）见：`cow-go/doc/rpc-stream/README.md`

## 其他文档

- 框架使用说明见仓库根目录 [README.md](../README.md)
