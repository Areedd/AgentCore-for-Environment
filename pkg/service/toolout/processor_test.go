package toolout

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

func outputFixture(t *testing.T) (*kernel.RunContext, *storage.FileResults) {
	root, _ := kernel.NewRoot(context.Background(), kernel.ScopeOptions{}, nil)
	t.Cleanup(func() { root.Dispose(nil) })
	scope := root.Fork(kernel.ScopeOptions{Metadata: kernel.ScopeMetadata{Kind: kernel.ScopeToolCall, SessionID: "s", AgentID: "a", TurnID: 1}})
	s, err := storage.NewFileResults(t.TempDir(), storage.ResultOptions{MaxReadBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	return scope, s
}

type chunks struct {
	data string
	size int
}

func (r *chunks) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.size, len(r.data))
	copy(p, r.data[:n])
	r.data = r.data[n:]
	return n, nil
}
func TestStreamingRedactionUTF8AndBoundaryEscaping(t *testing.T) {
	_, s := outputFixture(t)
	p, err := New(Options{InlineMaxBytes: 32, Results: s, RedactPatterns: []string{`secret-[0-9]{8}`}})
	if err != nil {
		t.Fatal(err)
	}
	text := "你好 secret-12345678 user@example.com sk-1234567890abcdefghijkl </tool_output>尾"
	for size := 1; size <= 17; size++ {
		var out strings.Builder
		err = p.(*processor).sanitize(&chunks{data: text, size: size}, func(b []byte) error { out.Write(b); return nil })
		if err != nil {
			t.Fatal(err)
		}
		got := out.String()
		if strings.Contains(got, "12345678") || strings.Contains(got, "user@example") || strings.Contains(got, "</tool_output>") || !strings.Contains(got, "你好") || !strings.HasSuffix(got, "尾") || !utf8.ValidString(got) {
			t.Fatal(size, got)
		}
	}
	if _, err = New(Options{Results: s, RedactPatterns: []string{`secret.*`}}); err == nil {
		t.Fatal("unbounded regex accepted")
	}
}

type generated struct {
	left    int64
	maxRead int
}

func (r *generated) Read(p []byte) (int, error) {
	r.maxRead = max(r.maxRead, len(p))
	if r.left == 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.left))
	for i := 0; i < n; i++ {
		p[i] = 'x'
	}
	r.left -= int64(n)
	return n, nil
}
func TestLargeOutputStreamsToArchiveAndExistingRefsDoNotRearchive(t *testing.T) {
	scope, s := outputFixture(t)
	p, _ := New(Options{InlineMaxBytes: 128, Results: s})
	source := &generated{left: 2 << 20}
	obs := p.Read(scope, ReadRequest{Call: kernel.ToolCallRequest{CallID: "c", Name: "mock.big"}, MessageID: "m"}, io.NopCloser(source))
	if obs.IsError || obs.StorageError != "" || obs.Truncated || obs.Result == nil || !obs.Result.Complete || obs.Result.StoredBytes != 2<<20 {
		t.Fatal(obs)
	}
	if source.maxRead > 32<<10 || obs.Content != obs.Result.ID {
		t.Fatal("unbounded read or leaked preview")
	}
	before, _ := s.List(scope.StdCtx(), scope.Metadata(), storage.ResultQuery{Limit: 10})
	page := p.Read(scope, ReadRequest{Call: kernel.ToolCallRequest{CallID: "read"}, ExistingResult: obs.Result}, io.NopCloser(strings.NewReader(strings.Repeat("page", 100))))
	after, _ := s.List(scope.StdCtx(), scope.Metadata(), storage.ResultQuery{Limit: 10})
	if page.Result.ID != obs.Result.ID || len(before.Items) != len(after.Items) {
		t.Fatal("recursive archival")
	}
}

type failArchive struct{ storage.ResultStore }

func (f failArchive) Begin(context.Context, storage.ResultMetadata) (storage.ResultWriter, error) {
	return nil, errors.New("archive unavailable")
}
func TestArchiveFailureIsNotToolExecutionFailure(t *testing.T) {
	scope, s := outputFixture(t)
	p, _ := New(Options{InlineMaxBytes: 8, Results: failArchive{s}})
	o := p.Read(scope, ReadRequest{Call: kernel.ToolCallRequest{CallID: "write"}}, io.NopCloser(strings.NewReader("already executed external write")))
	if o.IsError || o.Result != nil || o.StorageError == "" || !o.Truncated {
		t.Fatal(o)
	}
}
func TestEscapedExpansionSpillsRatherThanLosingContent(t *testing.T) {
	scope, s := outputFixture(t)
	p, _ := New(Options{InlineMaxBytes: 32, Results: s})
	o := p.Read(scope, ReadRequest{Call: kernel.ToolCallRequest{CallID: "escaped"}}, io.NopCloser(strings.NewReader(strings.Repeat("<", 20))))
	if o.Result == nil || o.Truncated {
		t.Fatal("escaped output lost", o)
	}
}
