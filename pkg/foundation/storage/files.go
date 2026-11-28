package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

var ErrQuota = errors.New("result archive quota exceeded")

type ResultOptions struct {
	MaxObjectBytes, QuotaBytes, MaxReadBytes int64
	MaxObjects                               int
}

// FileResults 在宿主进程内独占存档目录。只对外展示写入完成的目录，启动时清除未完成的目录。
type FileResults struct {
	mu        sync.Mutex
	root      string
	opts      ResultOptions
	items     map[string]ResultMetadata
	byMessage map[[3]string]kernel.ResultRef
	used      map[string]int64
	active    int
}

func NewFileResults(root string, opts ResultOptions) (*FileResults, error) {
	if opts.MaxObjectBytes == 0 {
		opts.MaxObjectBytes = 16 << 20
	}
	if opts.QuotaBytes == 0 {
		opts.QuotaBytes = 128 << 20
	}
	if opts.MaxReadBytes == 0 {
		opts.MaxReadBytes = 64 << 10
	}
	if opts.MaxObjects == 0 {
		opts.MaxObjects = 10000
	}
	if root == "" || opts.MaxObjectBytes < 1 || opts.QuotaBytes < 1 || opts.MaxReadBytes < 4 || opts.MaxObjects < 1 {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	s := &FileResults{root: root, opts: opts, items: map[string]ResultMetadata{}, byMessage: map[[3]string]kernel.ResultRef{}, used: map[string]int64{}}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".pending-") {
			if err = os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
				return nil, err
			}
			continue
		}
		if !e.IsDir() {
			continue
		}
		if !validID(e.Name()) {
			return nil, ErrInvalid
		}
		raw, err := os.ReadFile(filepath.Join(root, e.Name(), "meta.json"))
		if err != nil {
			return nil, err
		}
		var m ResultMetadata
		if err = json.Unmarshal(raw, &m); err != nil {
			return nil, err
		}
		st, err := os.Stat(filepath.Join(root, e.Name(), "body"))
		if err != nil {
			return nil, err
		}
		if m.Ref.ID != e.Name() || st.Size() != m.Ref.StoredBytes || m.SessionID == "" || m.AgentID == "" {
			return nil, ErrInvalid
		}
		s.index(m)
		s.used[m.SessionID] += st.Size()
	}
	return s, nil
}
func validID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}
func randomID() string { var b [16]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) }

type fileWriter struct {
	mu       sync.Mutex
	store    *FileResults
	ctx      context.Context
	metadata ResultMetadata
	dir      string
	file     *os.File
	size     int64
	closed   bool
	failed   error
}

func (s *FileResults) Begin(ctx context.Context, m ResultMetadata) (ResultWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.SessionID == "" || m.AgentID == "" {
		return nil, ErrForbidden
	}
	s.mu.Lock()
	if len(s.items)+s.active >= s.opts.MaxObjects {
		s.mu.Unlock()
		return nil, ErrQuota
	}
	s.active++
	s.mu.Unlock()
	dir, err := os.MkdirTemp(s.root, ".pending-")
	if err != nil {
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "body"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		os.RemoveAll(dir)
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
		return nil, err
	}
	m.Ref = kernel.ResultRef{ID: randomID()}
	m.CreatedAt = now()
	return &fileWriter{store: s, ctx: ctx, metadata: m, dir: dir, file: f}, nil
}
func (w *fileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	if w.failed != nil {
		return 0, w.failed
	}
	if err := w.ctx.Err(); err != nil {
		w.failed = err
		return 0, err
	}
	s := w.store
	s.mu.Lock()
	if int64(len(p)) > s.opts.MaxObjectBytes-w.size || int64(len(p)) > s.opts.QuotaBytes-s.used[w.metadata.SessionID] {
		s.mu.Unlock()
		w.failed = ErrQuota
		return 0, ErrQuota
	}
	s.used[w.metadata.SessionID] += int64(len(p))
	s.mu.Unlock()
	n, err := w.file.Write(p)
	w.size += int64(n)
	s.mu.Lock()
	s.used[w.metadata.SessionID] -= int64(len(p) - n)
	s.mu.Unlock()
	if err != nil {
		w.failed = err
	}
	return n, err
}
func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
func (w *fileWriter) abort() error {
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.file.Close()
	remove := os.RemoveAll(w.dir)
	w.store.mu.Lock()
	w.store.used[w.metadata.SessionID] -= w.size
	w.store.active--
	w.store.mu.Unlock()
	return errors.Join(err, remove)
}
func (w *fileWriter) Abort(context.Context) error { w.mu.Lock(); defer w.mu.Unlock(); return w.abort() }
func (w *fileWriter) Finish(ctx context.Context, complete bool) (kernel.ResultRef, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return kernel.ResultRef{}, os.ErrClosed
	}
	fail := func(err error) (kernel.ResultRef, error) { _ = w.abort(); return kernel.ResultRef{}, err }
	if w.failed != nil {
		return fail(w.failed)
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if err := w.ctx.Err(); err != nil {
		return fail(err)
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return fail(err)
	}
	reader := bufio.NewReader(w.file)
	for {
		r, n, err := reader.ReadRune()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(err)
		}
		if r == utf8.RuneError && n == 1 {
			return fail(ErrInvalid)
		}
		if err = ctx.Err(); err != nil {
			return fail(err)
		}
	}
	w.metadata.Ref.StoredBytes = w.size
	w.metadata.Ref.Complete = complete
	raw, err := json.Marshal(w.metadata)
	if err != nil {
		return fail(err)
	}
	mf, err := os.OpenFile(filepath.Join(w.dir, "meta.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fail(err)
	}
	_, writeErr := mf.Write(raw)
	err = errors.Join(writeErr, mf.Sync(), mf.Close())
	if err != nil {
		return fail(err)
	}
	if err = w.file.Sync(); err != nil {
		return fail(err)
	}
	if err = w.file.Close(); err != nil {
		return fail(err)
	}
	if err = syncDir(w.dir); err != nil {
		return fail(err)
	}
	if err = ctx.Err(); err != nil {
		return fail(err)
	}
	target := filepath.Join(w.store.root, w.metadata.Ref.ID)
	if err = os.Rename(w.dir, target); err != nil {
		return fail(err)
	}
	w.dir = target
	if err = syncDir(w.store.root); err != nil {
		return fail(err)
	}
	w.closed = true
	w.store.mu.Lock()
	w.store.index(w.metadata)
	w.store.active--
	w.store.mu.Unlock()
	return w.metadata.Ref, nil
}

// index 在启动扫描期间或持锁时调用。多个旧存档共用消息 ID 时沿用 List 的编号顺序。
func (s *FileResults) index(m ResultMetadata) {
	s.items[m.Ref.ID] = m
	key := [3]string{m.SessionID, m.AgentID, m.MessageID}
	if prior, ok := s.byMessage[key]; !ok || prior.ID > m.Ref.ID {
		s.byMessage[key] = m.Ref
	}
}

// MessageResult 仅查询当前会话、当前 Agent 已落盘的消息存档。
func (s *FileResults) MessageResult(scope kernel.ScopeMetadata, id string) (kernel.ResultRef, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ref, ok := s.byMessage[[3]string{scope.SessionID, scope.AgentID, id}]
	return ref, ok
}
func (s *FileResults) metadata(scope kernel.ScopeMetadata, id string) (ResultMetadata, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.items[id]
	if !ok || scope.SessionID == "" || scope.AgentID == "" || m.SessionID != scope.SessionID || m.AgentID != scope.AgentID {
		return ResultMetadata{}, ErrNotFound
	}
	return m, nil
}
func (s *FileResults) List(ctx context.Context, scope kernel.ScopeMetadata, q ResultQuery) (ResultList, error) {
	if err := ctx.Err(); err != nil {
		return ResultList{}, err
	}
	if scope.SessionID == "" || scope.AgentID == "" {
		return ResultList{}, ErrForbidden
	}
	if q.Limit <= 0 || q.Limit > 100 {
		return ResultList{}, ErrInvalid
	}
	s.mu.Lock()
	var items []ResultMetadata
	for id, m := range s.items {
		if m.SessionID == scope.SessionID && m.AgentID == scope.AgentID && id > q.Cursor && (q.ID == "" || q.ID == id) && strings.Contains(m.ToolName+" "+m.CallID+" "+m.MessageID, q.Query) {
			items = append(items, m)
		}
	}
	s.mu.Unlock()
	sort.Slice(items, func(i, j int) bool { return items[i].Ref.ID < items[j].Ref.ID })
	r := ResultList{Items: items}
	if len(items) > q.Limit {
		r.Items = items[:q.Limit]
		r.NextCursor = r.Items[len(r.Items)-1].Ref.ID
	}
	return r, nil
}
func (s *FileResults) Read(ctx context.Context, scope kernel.ScopeMetadata, id string, offset, max int64) (ResultPage, error) {
	if err := ctx.Err(); err != nil {
		return ResultPage{}, err
	}
	m, err := s.metadata(scope, id)
	if err != nil {
		return ResultPage{}, err
	}
	if offset < 0 || offset > m.Ref.StoredBytes || max < 4 || max > s.opts.MaxReadBytes {
		return ResultPage{}, ErrInvalid
	}
	f, err := os.Open(filepath.Join(s.root, id, "body"))
	if err != nil {
		return ResultPage{}, err
	}
	defer f.Close()
	buf := make([]byte, min(max, m.Ref.StoredBytes-offset))
	n, err := f.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return ResultPage{}, err
	}
	buf = buf[:n]
	if len(buf) > 0 && !utf8.RuneStart(buf[0]) {
		return ResultPage{}, ErrInvalid
	}
	for len(buf) > 0 && !utf8.Valid(buf) {
		buf = buf[:len(buf)-1]
	}
	if err = ctx.Err(); err != nil {
		return ResultPage{}, err
	}
	next := offset + int64(len(buf))
	return ResultPage{Result: m.Ref, Offset: offset, Content: string(buf), NextOffset: next, HasMore: next < m.Ref.StoredBytes}, nil
}
func (s *FileResults) Search(ctx context.Context, scope kernel.ScopeMetadata, q ResultQuery) (ResultMatches, error) {
	if q.ID == "" || q.Query == "" || len(q.Query) > 1024 || !utf8.ValidString(q.Query) || q.Limit <= 0 || q.Limit > 100 {
		return ResultMatches{}, ErrInvalid
	}
	m, err := s.metadata(scope, q.ID)
	if err != nil {
		return ResultMatches{}, err
	}
	start := int64(0)
	if q.Cursor != "" {
		start, err = strconv.ParseInt(q.Cursor, 10, 64)
		if err != nil || start < 0 || start > m.Ref.StoredBytes {
			return ResultMatches{}, ErrInvalid
		}
	}
	f, err := os.Open(filepath.Join(s.root, q.ID, "body"))
	if err != nil {
		return ResultMatches{}, err
	}
	defer f.Close()
	if _, err = f.Seek(start, io.SeekStart); err != nil {
		return ResultMatches{}, err
	}
	var out ResultMatches
	var tail []byte
	base := start
	buf := make([]byte, 32<<10)
	for {
		if err = ctx.Err(); err != nil {
			return ResultMatches{}, err
		}
		n, readErr := f.Read(buf)
		data := append(tail, buf[:n]...)
		for pos := 0; pos <= len(data); {
			i := bytes.Index(data[pos:], []byte(q.Query))
			if i < 0 {
				break
			}
			at := pos + i
			offset := base + int64(at)
			page, err := s.Read(ctx, scope, q.ID, offset, min(s.opts.MaxReadBytes, 256))
			if err != nil {
				return ResultMatches{}, err
			}
			out.Items = append(out.Items, ResultMatch{ResultID: q.ID, Offset: offset, Excerpt: page.Content})
			pos = at + len(q.Query)
			if len(out.Items) == q.Limit {
				if offset+int64(len(q.Query)) < m.Ref.StoredBytes {
					out.NextCursor = strconv.FormatInt(offset+int64(len(q.Query)), 10)
				}
				return out, nil
			}
		}
		keep := min(len(q.Query)-1, len(data))
		base += int64(len(data) - keep)
		tail = append([]byte(nil), data[len(data)-keep:]...)
		if readErr == io.EOF {
			return out, nil
		}
		if readErr != nil {
			return ResultMatches{}, readErr
		}
		if n == 0 {
			return ResultMatches{}, io.ErrNoProgress
		}
	}
}

var _ ResultStore = (*FileResults)(nil)
