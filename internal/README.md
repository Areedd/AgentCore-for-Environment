# internal 目录

`internal` 是 Go 的导入可见性边界，不代表这一目录中的代码都是测试或同一业务层。

| 目录 | 职责 | 是否用于正常运行 |
| --- | --- | --- |
| `host` | 装配 Core、会话服务与资源收尾 | 是 |
| `host/mcpclient` | MCP 连接、工具发现/调用、stdio 直接子进程生命周期 | 接入 MCP 时 |
| `demo` | 演示环境和离线模型 | 是；离线模型由 `--demo` 开启 |
| `envfile` | 字面量 `.env` 解析 | 是 |
| `copyutil`、`schemautil` | 内部拷贝、Schema 辅助 | 是 |
| `testutil/controltest` | 测试依赖装配和假模型 | 否 |
| `testutil/mockenv` | 可控阻塞、超长输出等测试环境 | 否 |
| `testutil/acptest` | 离线 ACP 客户端夹具 | 否 |

单元测试放在被测包旁边的 `*_test.go` 中，正常 `go build` 不包含它们。可复用测试夹具放在 `testutil`，运行代码禁止导入；demo 使用自己的环境实现。MCP 测试子进程由测试二进制提供，没有额外常驻服务或生产测试入口。
