// acp 包通过标准输入输出，将每行一个 JSON-RPC 消息的 ACP v1 协议适配到 Core 的进程内网关，无需监听网络端口。
package acp

import (
	"context"
	"io"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
)

type NamedValue struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPServer 描述 ACP 客户端提供的 MCP 连接，由宿主解析。省略 Type 表示使用 stdio。Command 指定可执行文件的名称或路径，参数单独传递，不经 shell 展开。
type MCPServer struct {
	Type    string       `json:"type,omitempty"`
	Name    string       `json:"name"`
	Command string       `json:"command,omitempty"`
	Args    []string     `json:"args,omitempty"`
	Env     []NamedValue `json:"env,omitempty"`
	URL     string       `json:"url,omitempty"`
	Headers []NamedValue `json:"headers,omitempty"`
}
type NewSessionRequest struct {
	Cwd        string      `json:"cwd"`
	MCPServers []MCPServer `json:"mcpServers"`
	Preset     string      `json:"preset,omitempty"`
}

type Options struct {
	// Run 接管这些流。即使发生错误，Close 也必须能解除阻塞的 Read 和 Write。
	Input     io.ReadCloser
	Output    io.WriteCloser
	Submitter gateway.EventSubmitter
	Stream    gateway.ReliableStream
	// Prepare 在对外返回会话前执行有界、可取消的宿主 I/O，绑定会话专用的工具和上下文，不修改进程工作目录。关闭宿主时先等待 Manager 退出，再释放连接。
	Prepare     func(context.Context, string, NewSessionRequest) error
	MaxSessions int
	MCPHTTP     bool
}
