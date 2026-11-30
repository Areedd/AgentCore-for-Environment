// Package mcp adapts a standalone MCP server to the AgentCore environment contract.
package mcp

import (
	"context"

	"github.com/Areedd/AgentCore-for-Environment/internal/host/mcpclient"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
)

type Server = acp.MCPServer
type Client = mcpclient.Client

// Connect supports stdio, including a container running an MCP server, and
// remote Streamable HTTP. The caller owns the returned client's lifetime.
func Connect(ctx context.Context, cwd string, server Server) (*Client, error) {
	return mcpclient.Connect(ctx, cwd, server)
}
