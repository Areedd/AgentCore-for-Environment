package localshell

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestInterruptedShellKeepsPreviousDirectory(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = run(ctx, dir, "cd / && sleep 10 | cat")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("interruption did not stop the pipeline promptly")
	}
	got, err := run(context.Background(), dir, "mkdir 'a b' && cd 'a b' && printf error >&2; exit 7")
	if err != nil || got.ExitCode != 7 || got.Output != "error" || got.Cwd != filepath.Join(dir, "a b") {
		t.Fatal(got, err)
	}
}

func TestShellLargeOutput(t *testing.T) {
	got, err := run(context.Background(), t.TempDir(), "head -c 1100000 /dev/zero | tr '\\000' x")
	if err != nil || got.ExitCode != 0 || !got.Truncated || len(got.Output) != 1<<20 || strings.Trim(got.Output, "x") != "" {
		t.Fatal(len(got.Output), err)
	}
}
