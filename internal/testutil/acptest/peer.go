// acptest 包提供用于离线协议测试的 ACP 客户端。
package acptest

import (
	"bufio"
	"encoding/json"
	"io"
	"testing"
	"time"
)

type Message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}
type Peer struct {
	Input    *io.PipeReader
	Output   *io.PipeWriter
	write    *io.PipeWriter
	read     *io.PipeReader
	messages chan Message
	done     chan struct{}
}

func New(t *testing.T) *Peer {
	t.Helper()
	input, write := io.Pipe()
	read, output := io.Pipe()
	p := &Peer{Input: input, Output: output, write: write, read: read, messages: make(chan Message, 512), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		defer close(p.messages)
		scanner := bufio.NewScanner(read)
		scanner.Buffer(make([]byte, 4096), 2<<20)
		for scanner.Scan() {
			var m Message
			if json.Unmarshal(scanner.Bytes(), &m) != nil {
				return
			}
			p.messages <- m
		}
	}()
	t.Cleanup(func() { p.Close(); <-p.done })
	return p
}
func (p *Peer) Close() { _ = p.write.Close(); _ = p.read.Close() }
func (p *Peer) Send(t *testing.T, id any, method string, params any) {
	t.Helper()
	msg := map[string]any{"jsonrpc": "2.0", "method": method, "params": params}
	if id != nil {
		msg["id"] = id
	}
	p.Write(t, msg)
}
func (p *Peer) Write(t *testing.T, msg any) {
	t.Helper()
	if err := json.NewEncoder(p.write).Encode(msg); err != nil {
		t.Fatal(err)
	}
}
func (p *Peer) Receive(t *testing.T) Message {
	t.Helper()
	select {
	case m, ok := <-p.messages:
		if !ok {
			t.Fatal("ACP peer disconnected")
		}
		if m.JSONRPC != "2.0" {
			t.Fatal("invalid JSON-RPC envelope")
		}
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("ACP response timeout")
		return Message{}
	}
}
func (p *Peer) UntilID(t *testing.T, id any) (Message, []Message) {
	t.Helper()
	b, _ := json.Marshal(id)
	var updates []Message
	for {
		m := p.Receive(t)
		if string(m.ID) == string(b) {
			return m, updates
		}
		updates = append(updates, m)
	}
}
func (p *Peer) Initialize(t *testing.T) {
	t.Helper()
	p.Send(t, 0, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}})
	m, _ := p.UntilID(t, 0)
	if m.Error != nil {
		t.Fatalf("initialize: %+v", m.Error)
	}
}
