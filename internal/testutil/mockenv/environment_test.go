package mockenv

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

func TestCloseUnblocksActiveOutput(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	env, err := New(Options{Name: "mock", Handler: func(context.Context, kernel.ToolCallRequest) (toolrouter.CallResult, error) {
		return toolrouter.CallResult{Output: reader}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := env.CallTool(context.Background(), kernel.ToolCallRequest{CallID: "active"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := result.Output.Read(make([]byte, 1)); done <- err }()
	if err = env.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("closed fixture still readable")
		}
	case <-time.After(time.Second):
		t.Fatal("fixture close leaked active output")
	}
}
