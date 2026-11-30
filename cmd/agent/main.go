// agent 命令提供终端交互，并用 SQLite 保存会话。--demo 使用离线模型，普通模式按字面值读取 .env 中的凭证。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Areedd/AgentCore-for-Environment/internal/envfile"
	"github.com/Areedd/AgentCore-for-Environment/internal/host"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway/acp"
	ingress "github.com/Areedd/AgentCore-for-Environment/pkg/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/Areedd/AgentCore-for-Environment/pkg/preset"
)

type inputOptions struct {
	SessionID   string
	Preset      string
	Interactive bool
	ACP         bool
}

func parseOptions(args []string, stderr io.Writer) (host.Options, inputOptions, error) {
	opts := host.DefaultOptions()
	flags := flag.NewFlagSet("agentcore", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var input inputOptions
	var envPath, toolNames, assemblyPath string
	flags.StringVar(&assemblyPath, "assembly", "", "YAML host and preset configuration")
	flags.StringVar(&input.Preset, "preset", "", "preset for the terminal session")
	flags.StringVar(&input.SessionID, "session", "default", "local session ID; reuse it to load durable history")
	flags.BoolVar(&input.Interactive, "interactive", false, "force line/command mode when stdin is a pipe")
	flags.BoolVar(&input.ACP, "acp", false, "serve Agent Client Protocol v1 over stdin/stdout (no listening port)")
	flags.StringVar(&envPath, "env-file", ".env", "literal dotenv file; empty disables loading")
	flags.StringVar(&opts.DataDir, "data-dir", opts.DataDir, "Core database/result directory")
	flags.BoolVar(&opts.Demo, "demo", false, "offline scripted model; no paid API requests")
	flags.StringVar(&opts.Config.Model.Name, "model", opts.Config.Model.Name, "OpenAI-compatible model ID")
	flags.StringVar(&opts.Config.Model.BaseURL, "base-url", opts.Config.Model.BaseURL, "model endpoint base URL")
	flags.StringVar(&opts.Thinking, "thinking", opts.Thinking, "provider thinking mode: enabled, disabled, or empty to omit")
	flags.StringVar(&toolNames, "tools", "", "comma-separated allowed tools; empty=all, none=only finish/fail/notify")
	flags.Int64Var(&opts.MaxOutputTokens, "max-output-tokens", opts.MaxOutputTokens, "maximum output tokens per model request")
	flags.Int64Var(&opts.Config.TurnBudget.MaxSteps, "max-steps", opts.Config.TurnBudget.MaxSteps, "maximum turn steps")
	flags.Int64Var(&opts.Config.TurnBudget.MaxTokens, "max-tokens", opts.Config.TurnBudget.MaxTokens, "turn token circuit-breaker threshold (0 = unlimited)")
	flags.Int64Var(&opts.Config.SessionBudget.MaxTokens, "session-max-tokens", opts.Config.SessionBudget.MaxTokens, "session token circuit-breaker threshold (0 = unlimited)")
	flags.Int64Var(&opts.Config.Model.MaxConcurrency, "model-concurrency", opts.Config.Model.MaxConcurrency, "maximum concurrent model requests")
	flags.IntVar(&opts.Config.ContextWindow, "context-window", opts.Config.ContextWindow, "input/output context budget")
	flags.IntVar(&opts.Config.ContextDropTurns, "context-drop-turns", opts.Config.ContextDropTurns, "old conversation turns to remove per batch when the window is exceeded (0 disables removal)")
	flags.IntVar(&opts.MaxSessions, "max-sessions", opts.MaxSessions, "maximum admitted session IDs per process")
	flags.DurationVar(&opts.ModelTimeout, "model-timeout", opts.ModelTimeout, "model request timeout")
	flags.DurationVar(&opts.Config.ToolTimeout, "tool-timeout", opts.Config.ToolTimeout, "per-tool timeout")
	flags.DurationVar(&opts.CommitTimeout, "commit-timeout", opts.CommitTimeout, "session commit timeout")
	flags.DurationVar(&opts.ShutdownTimeout, "shutdown-timeout", opts.ShutdownTimeout, "orderly shutdown timeout")
	if err := flags.Parse(args); err != nil {
		return opts, inputOptions{}, err
	}
	if flags.NArg() != 0 {
		return opts, inputOptions{}, errors.New("unexpected positional arguments")
	}
	explicit := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if input.ACP && (explicit["session"] || input.Interactive || input.Preset != "") {
		return opts, inputOptions{}, errors.New("--acp cannot be combined with --session, --interactive or --preset")
	}
	values, err := envfile.Load(envPath)
	if err != nil {
		if !(os.IsNotExist(err) && !explicit["env-file"]) {
			return opts, inputOptions{}, errors.New("cannot load dotenv file (values are not logged)")
		}
		values = map[string]string{}
	}
	lookup := func(keys ...string) (string, bool) {
		for _, key := range keys {
			if value, ok := os.LookupEnv(key); ok {
				return value, true
			}
		}
		for _, key := range keys {
			if value, ok := values[key]; ok {
				return value, true
			}
		}
		return "", false
	}
	for name, entry := range map[string]struct {
		key    string
		target *string
	}{"model": {"AGENT_MODEL", &opts.Config.Model.Name}, "base-url": {"AGENT_BASE_URL", &opts.Config.Model.BaseURL}, "thinking": {"AGENT_THINKING", &opts.Thinking}} {
		if !explicit[name] {
			if value, ok := lookup(entry.key); ok {
				*entry.target = value
			}
		}
	}
	if value, ok := lookup("AGENT_API_KEY", "DMXAPI_KEY", "API_KEY"); ok {
		opts.Config.Model.APIKey = value
	}
	if toolNames == "none" {
		opts.AllowedTools = []string{}
	} else if toolNames != "" {
		for _, name := range strings.Split(toolNames, ",") {
			name = strings.TrimSpace(name)
			if name == "" {
				return opts, inputOptions{}, errors.New("invalid tool list")
			}
			opts.AllowedTools = append(opts.AllowedTools, name)
		}
	}
	if err := gateway.ValidateSessionID(input.SessionID); err != nil {
		return opts, inputOptions{}, err
	}
	if assemblyPath != "" {
		file, err := os.Open(assemblyPath)
		if err != nil {
			return opts, inputOptions{}, err
		}
		cfg, err := preset.ReadConfig(file)
		_ = file.Close()
		if err != nil {
			return opts, inputOptions{}, err
		}
		opts.Assembly = &cfg
	}
	return opts, input, nil
}

func interact(ctx context.Context, opts host.Options, sessionID string, stdin io.ReadCloser, stdout, stderr io.Writer, interactive bool) error {
	return serve(ctx, opts, ingress.CLI{Options: gateway.CLIOptions{SessionID: sessionID, Input: stdin, Output: stdout, Status: stderr, Interactive: interactive}})
}

func serve(ctx context.Context, opts host.Options, gateways ...ingress.Gateway) error {
	app, err := host.Open(context.Background(), opts, host.Dependencies{})
	if err != nil {
		return err
	}
	runErr := app.RunGateways(ctx, gateways...)
	stopCtx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
	defer cancel()
	return errors.Join(runErr, app.Shutdown(stopCtx, kernel.ErrShutdown))
}

func run(args []string, stdin *os.File, stdout, stderr io.Writer) error {
	opts, input, err := parseOptions(args, stderr)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var config preset.HostConfig
	if opts.Assembly != nil {
		config = opts.Assembly.Host
	}
	names := config.Gateways
	if input.ACP {
		if len(names) > 0 {
			return errors.New("--acp cannot be combined with host.gateways")
		}
		names = []string{"acp"}
	}
	if names == nil {
		names = []string{"cli"}
	}
	if len(names) == 0 {
		return errors.New("no gateways selected")
	}
	var selectedStdio string
	for _, name := range names {
		switch name {
		case "cli", "tui", "acp":
			if selectedStdio != "" {
				return errors.New("select at most one stdio gateway")
			}
			selectedStdio = name
		}
	}
	var reader io.ReadCloser
	var interactive bool
	if selectedStdio != "" {
		info, err := stdin.Stat()
		if err != nil {
			return err
		}
		reader, err = newCLIInput(stdin)
		if err != nil {
			return err
		}
		defer reader.Close()
		interactive = input.Interactive || info.Mode()&os.ModeCharDevice != 0
	}
	var output io.WriteCloser
	if selectedStdio == "acp" {
		output, err = acpOutput(stdout)
		if err != nil {
			return err
		}
		defer output.Close()
	}
	registry := ingress.NewRegistry()
	register := func(name string, f ingress.Factory) error { return registry.Register(name, f) }
	for _, g := range []ingress.Gateway{
		ingress.CLI{Options: gateway.CLIOptions{SessionID: input.SessionID, Input: reader, Output: stdout, Status: stderr, Interactive: interactive}, Preset: input.Preset},
		ingress.CLI{Options: gateway.CLIOptions{SessionID: input.SessionID, Input: reader, Output: stdout, Status: stderr, Interactive: true}, TUI: true, Preset: input.Preset},
		ingress.ACP{Options: acp.Options{Input: reader, Output: output, MaxSessions: opts.MaxSessions, MCPHTTP: true}},
		ingress.HTTP{Address: config.HTTP.Address, Token: os.Getenv(config.HTTP.TokenEnv)},
		ingress.HTTP{Address: config.Webhook.Address, Token: os.Getenv(config.Webhook.TokenEnv), Webhook: true},
	} {
		if err := register(g.Name(), func() (ingress.Gateway, error) { return g, nil }); err != nil {
			return err
		}
	}
	if err := register("cron", func() (ingress.Gateway, error) { return ingress.NewCron(config.Cron) }); err != nil {
		return err
	}
	gateways, err := registry.Resolve(names)
	if err != nil {
		return err
	}
	return serve(ctx, opts, gateways...)
}

func acpOutput(stdout io.Writer) (io.WriteCloser, error) {
	if file, ok := stdout.(*os.File); ok {
		fd, err := syscall.Dup(int(file.Fd()))
		if err != nil {
			return nil, err
		}
		if err = syscall.SetNonblock(fd, true); err != nil {
			_ = syscall.Close(fd)
			return nil, err
		}
		return os.NewFile(uintptr(fd), "acp-stdout"), nil
	}
	if output, ok := stdout.(io.WriteCloser); ok {
		return output, nil
	}
	return nil, errors.New("ACP stdout must support cancellable Close")
}
func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "agentcore:", err)
		os.Exit(1)
	}
}
