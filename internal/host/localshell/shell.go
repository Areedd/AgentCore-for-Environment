// localshell 为默认宿主提供会话级本机命令行。每次调用启动一个前台 shell，只继承上次的工作目录。
package localshell

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/service/toolrouter"
)

type Environment struct{}

const sessionKey kernel.ServiceKey = "host.local.shell"

type session struct {
	dir  string
	busy chan struct{}
}

// Bind 为每个会话创建独立状态。CLI 的空目录在首次执行时解析，ACP 使用创建会话时的绝对路径。
func Bind(scope *kernel.RunContext, dir string) error {
	return scope.Provide(sessionKey, &session{dir: dir, busy: make(chan struct{}, 1)})
}

func (Environment) Name() string { return "local" }

// CommandContext 会在调用上下文取消时终止命令的进程组。
func (Environment) NotifyCancel(string) error { return nil }
func (Environment) ListTools(ctx context.Context) ([]kernel.ToolDefinition, error) {
	return []kernel.ToolDefinition{{Name: "shell", Risk: kernel.RiskHigh,
		Description: "Run a non-interactive /bin/sh command on the host. The working directory carries over within this session; shell variables do not. Returns cwd, combined output, exit_code and truncated.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"command":{"type":"string","minLength":1}},"required":["command"],"additionalProperties":false}`),
	}}, ctx.Err()
}

func (Environment) CallTool(ctx context.Context, req kernel.ToolCallRequest) (toolrouter.CallResult, error) {
	if req.Name != "shell" {
		return toolrouter.CallResult{}, toolrouter.ErrUnknownTool
	}
	var args struct {
		Command string `json:"command"`
	}
	if err := json.Unmarshal(req.Arguments, &args); err != nil {
		return toolrouter.CallResult{}, err
	}
	if strings.TrimSpace(args.Command) == "" {
		return toolrouter.CallResult{}, errors.New("empty shell command")
	}
	scope, ok := kernel.FromContext(ctx)
	if !ok {
		return toolrouter.CallResult{}, errors.New("missing shell scope")
	}
	value, _ := scope.GetService(sessionKey)
	s, ok := value.(*session)
	if !ok {
		return toolrouter.CallResult{}, errors.New("missing shell session")
	}
	select {
	case s.busy <- struct{}{}:
		defer func() { <-s.busy }()
	case <-ctx.Done():
		return toolrouter.CallResult{}, context.Cause(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		return toolrouter.CallResult{}, err
	}
	if s.dir == "" {
		dir, err := os.Getwd()
		if err != nil {
			return toolrouter.CallResult{}, err
		}
		s.dir = dir
	}
	result, err := run(ctx, s.dir, args.Command)
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	s.dir = result.Cwd
	data, err := json.Marshal(result)
	if err != nil {
		return toolrouter.CallResult{}, err
	}
	return toolrouter.CallResult{Output: io.NopCloser(bytes.NewReader(data))}, nil
}

type shellResult struct {
	Cwd       string `json:"cwd"`
	Output    string `json:"output"`
	ExitCode  int    `json:"exit_code"`
	Truncated bool   `json:"truncated"`
}

// 持续消费超限后的输出，避免子进程阻塞或占用无界内存。
type capture struct {
	data      bytes.Buffer
	truncated bool
}

func (c *capture) Write(p []byte) (int, error) {
	count := min(len(p), (1<<20)-c.data.Len())
	c.data.Write(p[:count])
	c.truncated = c.truncated || count < len(p)
	return len(p), nil
}

func run(ctx context.Context, dir, command string) (shellResult, error) {
	result := shellResult{Cwd: dir}
	// 用专用描述符传递最终目录，命令输出可以任意重定向，也可包含换行或目录名。临时文件打开后立即取消目录项。
	state, err := os.CreateTemp("", "agentcore-cwd-*")
	if err != nil {
		return result, err
	}
	defer state.Close()
	if err = os.Remove(state.Name()); err != nil {
		return result, err
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", "trap 'command pwd -P >&3' 0\n"+command)
	cmd.Dir = dir
	// 保留宿主的 PATH 等命令环境，剔除 CLI 明确识别的模型凭证变量。
	cmd.Env = slices.DeleteFunc(cmd.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return key == "AGENT_API_KEY" || key == "DMXAPI_KEY" || key == "API_KEY"
	})
	cmd.ExtraFiles = []*os.File{state}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = time.Second
	var output capture
	cmd.Stdout, cmd.Stderr = &output, &output
	if err = cmd.Start(); err != nil {
		return result, err
	}
	err = cmd.Wait()
	// 该工具只运行前台作业，回收仍留在本次进程组的后台命令。
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if cause := context.Cause(ctx); cause != nil {
		return result, cause
	}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) && !errors.Is(err, exec.ErrWaitDelay) {
		return result, err
	}
	result.ExitCode = cmd.ProcessState.ExitCode()
	result.Output = output.data.String()
	result.Truncated = output.truncated || errors.Is(err, exec.ErrWaitDelay)
	raw, err := io.ReadAll(io.NewSectionReader(state, 0, 64<<10))
	if err != nil {
		return result, err
	}
	if cwd, ok := strings.CutSuffix(string(raw), "\n"); ok && filepath.IsAbs(cwd) {
		result.Cwd = cwd
	}
	return result, nil
}
