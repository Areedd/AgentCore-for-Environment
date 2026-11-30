package toolout

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"regexp/syntax"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/internal/copyutil"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

type processor struct {
	opts     Options
	patterns []*regexp.Regexp
	window   int
}

func New(opts Options) (Processor, error) {
	if opts.InlineMaxBytes == 0 {
		opts.InlineMaxBytes = DefaultInlineMaxBytes
	}
	if opts.ArchiveMaxBytes == 0 {
		opts.ArchiveMaxBytes = 16 << 20
	}
	if opts.PreviewMaxBytes == 0 {
		opts.PreviewMaxBytes = min(1024, opts.InlineMaxBytes)
	}
	if opts.InlineMaxBytes < 1 || opts.ArchiveMaxBytes < opts.InlineMaxBytes || opts.PreviewMaxBytes < 1 || opts.PreviewMaxBytes > opts.InlineMaxBytes || opts.Results == nil {
		return nil, errors.New("invalid output options")
	}
	p := &processor{opts: opts, window: 4}
	patterns := append([]string{`sk-[A-Za-z0-9_-]{16,256}`, `[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,128}\.[A-Za-z]{2,16}`}, opts.RedactPatterns...)
	for _, pattern := range patterns {
		tree, err := syntax.Parse(pattern, syntax.Perl)
		if err != nil {
			return nil, err
		}
		width, ok := maxWidth(tree)
		if !ok || width == 0 || width > 4096 {
			return nil, fmt.Errorf("stream redaction requires bounded pattern without assertions: %s", pattern)
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, err
		}
		p.patterns = append(p.patterns, re)
		p.window = max(p.window, width)
	}
	return p, nil
}
func maxWidth(r *syntax.Regexp) (int, bool) {
	switch r.Op {
	case syntax.OpEmptyMatch:
		return 0, true
	case syntax.OpLiteral:
		return len(r.Rune) * 4, true
	case syntax.OpCharClass, syntax.OpAnyCharNotNL, syntax.OpAnyChar:
		return 4, true
	case syntax.OpCapture, syntax.OpQuest:
		return maxWidth(r.Sub[0])
	case syntax.OpRepeat:
		if r.Max < 0 {
			return 0, false
		}
		n, ok := maxWidth(r.Sub[0])
		if n > 4096 || r.Max > 4096 {
			return 0, false
		}
		return n * r.Max, ok
	case syntax.OpConcat, syntax.OpAlternate:
		n := 0
		for _, sub := range r.Sub {
			w, ok := maxWidth(sub)
			if !ok {
				return 0, false
			}
			if r.Op == syntax.OpConcat {
				n += w
			} else {
				n = max(n, w)
			}
			if n > 4096 {
				return 0, false
			}
		}
		return n, true
	default:
		return 0, false
	}
}
func (p *processor) redact(buf []byte, safe int) ([]byte, int) {
	var spans [][2]int
	for i, re := range p.patterns {
		// 这些字面量是内置模式的必要条件。例如没有 @ 的普通日志可以跳过邮箱匹配，避免扫描数兆字节文本。
		if i == 0 && !bytes.Contains(buf, []byte("sk-")) {
			continue
		}
		if i == 1 && !bytes.ContainsRune(buf, '@') {
			continue
		}
		if prefix, _ := re.LiteralPrefix(); prefix != "" && !bytes.Contains(buf, []byte(prefix)) {
			continue
		}
		for _, m := range re.FindAllIndex(buf, -1) {
			spans = append(spans, [2]int{m[0], m[1]})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i][0] < spans[j][0] })
	for i := len(spans) - 1; i >= 0; i-- {
		s := spans[i]
		if s[0] < safe && s[1] > safe {
			safe = s[0]
		}
	}
	// 输出前缀时保留完整的 UTF-8 字符。
	for safe > 0 && safe < len(buf) && !utf8.RuneStart(buf[safe]) {
		safe--
	}
	var out []byte
	pos := 0
	for _, s := range spans {
		if s[1] > safe {
			continue
		}
		if s[1] <= pos {
			continue
		}
		if s[0] > pos {
			out = append(out, buf[pos:s[0]]...)
		}
		if s[0] >= pos {
			out = append(out, []byte("[REDACTED]")...)
		}
		pos = s[1]
	}
	out = append(out, buf[pos:safe]...)
	return out, safe
}

var escaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

func (p *processor) sanitize(reader io.Reader, write func([]byte) error) error {
	buf := make([]byte, 32<<10)
	var pending, utfTail []byte
	empty := 0
	for {
		n, readErr := reader.Read(buf)
		if n == 0 && readErr == nil {
			empty++
			if empty >= 100 {
				return io.ErrNoProgress
			}
			continue
		}
		empty = 0
		source := append(utfTail, buf[:n]...)
		pos := 0
		for pos < len(source) {
			if !utf8.FullRune(source[pos:]) && readErr == nil {
				break
			}
			r, size := utf8.DecodeRune(source[pos:])
			if r == utf8.RuneError && size == 1 {
				pending = append(pending, []byte("�")...)
			} else {
				pending = append(pending, source[pos:pos+size]...)
			}
			pos += size
		}
		utfTail = append([]byte(nil), source[pos:]...)
		safe := max(0, len(pending)-p.window)
		if readErr != nil {
			safe = len(pending)
		}
		redacted, consumed := p.redact(pending, safe)
		if len(redacted) > 0 {
			if err := write([]byte(escaper.Replace(string(redacted)))); err != nil {
				return err
			}
		}
		pending = append(pending[:0], pending[consumed:]...)
		if readErr != nil {
			if readErr == io.EOF {
				return nil
			}
			return readErr
		}
	}
}
func wrap(s string) string { return "<tool_output>\n" + s + "\n</tool_output>" }

const archiveService kernel.ServiceKey = "toolout.archive"

// ConfigureArchive selects the spill policy while retaining bounded previews.
func ConfigureArchive(scope *kernel.RunContext, enabled bool) error {
	return scope.Provide(archiveService, enabled)
}

// LimitPluginOutput sanitizes a rewritten observation and applies the fixed
// inline limit even when the original observation came from an archive.
func LimitPluginOutput(output Processor, content string) (string, bool) {
	p, ok := output.(*processor)
	if !ok {
		p = &processor{opts: Options{InlineMaxBytes: DefaultInlineMaxBytes}}
	}
	limit := p.opts.InlineMaxBytes
	truncated := int64(len(content)) > limit
	// Include enough lookahead to redact a pattern that crosses the size limit.
	if truncated {
		content = bounded(content, limit+min(int64(p.window), int64(len(content))-limit))
	}
	var safe strings.Builder
	_ = p.sanitize(strings.NewReader(content), func(b []byte) error { safe.Write(b); return nil })
	return wrap(bounded(safe.String(), limit)), truncated || int64(safe.Len()) > limit
}
func bounded(s string, n int64) string {
	if int64(len(s)) <= n {
		return s
	}
	s = s[:n]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
func (p *processor) NormalizeError(id string, err error) ToolObservation {
	message := "tool failed"
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, kernel.ErrUserInterrupt):
		message = "tool cancelled; external outcome may be unknown"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, kernel.ErrTimeout):
		message = "tool timed out; external outcome may be unknown"
	default:
		if err != nil {
			message = err.Error()
		}
	}
	var safe strings.Builder
	_ = p.sanitize(strings.NewReader(bounded(message, 4096)), func(b []byte) error { safe.Write(b); return nil })
	return ToolObservation{CallID: id, IsError: true, Content: wrap(safe.String())}
}
func (p *processor) Read(scope *kernel.RunContext, req ReadRequest, raw io.ReadCloser) ToolObservation {
	if raw == nil {
		return p.NormalizeError(req.Call.CallID, errors.New("missing tool output"))
	}
	defer raw.Close()
	stop := context.AfterFunc(scope.StdCtx(), func() { _ = raw.Close() })
	defer stop()
	prefix, readErr := io.ReadAll(io.LimitReader(raw, p.opts.InlineMaxBytes+1))
	o := ToolObservation{CallID: req.Call.CallID, Result: copyutil.Clone(req.ExistingResult)}
	if int64(len(prefix)) <= p.opts.InlineMaxBytes || req.ExistingResult != nil || readErr != nil {
		var safe strings.Builder
		_ = p.sanitize(bytes.NewReader(prefix), func(b []byte) error { safe.Write(b); return nil })
		text := safe.String()
		if int64(len(text)) <= p.opts.InlineMaxBytes || req.ExistingResult != nil || readErr != nil {
			o.Truncated = int64(len(prefix)) > p.opts.InlineMaxBytes || int64(len(text)) > p.opts.InlineMaxBytes || readErr != nil
			o.Content = wrap(bounded(text, p.opts.InlineMaxBytes))
			o.IsError = readErr != nil
			if cause := context.Cause(scope.StdCtx()); cause != nil {
				o.IsError = true
				o.Truncated = true
			}
			return o
		}
		// 短输入经净化后超过正文阈值，接下来用同一净化器处理并存档完整源内容。
	}
	if archive, present := scope.GetService(archiveService); present && archive == false {
		var safe strings.Builder
		_ = p.sanitize(bytes.NewReader(prefix), func(b []byte) error { safe.Write(b); return nil })
		o.Truncated = true
		o.Content = wrap(bounded(safe.String(), p.opts.InlineMaxBytes))
		return o
	}
	m := scope.Metadata()
	writer, err := p.opts.Results.Begin(scope.StdCtx(), storage.ResultMetadata{SessionID: m.SessionID, TurnID: m.TurnID, AgentID: m.AgentID, MessageID: req.MessageID, CallID: req.Call.CallID, ToolName: req.Call.Name})
	if err != nil {
		o.StorageError = err.Error()
		o.Truncated = true
		var safe strings.Builder
		_ = p.sanitize(bytes.NewReader(prefix), func(b []byte) error { safe.Write(b); return nil })
		o.Content = wrap(bounded(safe.String(), p.opts.PreviewMaxBytes))
		return o
	}
	defer writer.Abort(context.Background())
	var preview strings.Builder
	var stored int64
	var storageErr error
	limited := &io.LimitedReader{R: io.MultiReader(bytes.NewReader(prefix), raw), N: p.opts.ArchiveMaxBytes + 1}
	processErr := p.sanitize(limited, func(b []byte) error {
		if int64(preview.Len()) < p.opts.PreviewMaxBytes {
			preview.WriteString(bounded(string(b), p.opts.PreviewMaxBytes-int64(preview.Len())))
		}
		if int64(len(b)) > p.opts.ArchiveMaxBytes-stored {
			storageErr = storage.ErrQuota
			return storageErr
		}
		n, err := writer.Write(b)
		stored += int64(n)
		if err == nil && n != len(b) {
			err = io.ErrShortWrite
		}
		if err != nil {
			storageErr = err
		}
		return err
	})
	o.Content = wrap(preview.String())
	if storageErr != nil {
		o.StorageError = storageErr.Error()
		o.Truncated = true
		return o
	}
	complete := processErr == nil && limited.N > 0 && context.Cause(scope.StdCtx()) == nil
	o.Truncated = !complete
	o.IsError = processErr != nil
	ref, err := writer.Finish(scope.StdCtx(), complete)
	if err != nil {
		o.StorageError = err.Error()
		o.Truncated = true
		return o
	}
	o.Result = &ref
	o.Content = ref.ID
	return o
}
