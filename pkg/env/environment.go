// Package env exposes the common contract for environment plugins.
package env

import (
	"io"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type Environment = toolrouter.EnvironmentClient
type Factory func(*kernel.RunContext) (Environment, error)

// Own attaches environment lifetime to the session scope.
func Own(scope *kernel.RunContext, environment Environment) {
	if closer, ok := environment.(io.Closer); ok {
		scope.Effect(func() { _ = closer.Close() })
	}
}
