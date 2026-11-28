package acp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"unicode/utf8"
)

const MaxMessageBytes = 1 << 20

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
type envelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}
type incoming struct {
	raw []byte
	err error
}
type wire struct {
	in     chan incoming
	out    chan []byte
	failed chan error
	wg     sync.WaitGroup
}

func newWire(ctx context.Context, opts Options) *wire {
	w := &wire{in: make(chan incoming, 32), out: make(chan []byte, 128), failed: make(chan error, 1)}
	w.wg.Add(2)
	go func() {
		defer w.wg.Done()
		scanner := bufio.NewScanner(opts.Input)
		scanner.Buffer(make([]byte, 4096), MaxMessageBytes+1)
		for scanner.Scan() {
			raw := bytes.Clone(scanner.Bytes())
			select {
			case w.in <- incoming{raw: raw}:
			case <-ctx.Done():
				return
			}
		}
		err := scanner.Err()
		if err == nil {
			err = io.EOF
		}
		select {
		case w.in <- incoming{err: err}:
		case <-ctx.Done():
		}
	}()
	go func() {
		defer w.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case raw := <-w.out:
				n, err := opts.Output.Write(raw)
				if err == nil && n != len(raw) {
					err = io.ErrShortWrite
				}
				if err != nil {
					w.failed <- err
					return
				}
			}
		}
	}()
	return w
}
func (w *wire) send(msg envelope) error {
	msg.JSONRPC = "2.0"
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(raw) > 2*MaxMessageBytes {
		return errors.New("ACP output exceeds message bound")
	}
	select {
	case w.out <- append(raw, '\n'):
		return nil
	default:
		return errors.New("ACP output queue full")
	}
}
func validID(id json.RawMessage) bool {
	if len(id) == 0 || bytes.Equal(id, []byte("null")) {
		return false
	}
	var value any
	dec := json.NewDecoder(bytes.NewReader(id))
	dec.UseNumber()
	if dec.Decode(&value) != nil {
		return false
	}
	switch value.(type) {
	case string, json.Number:
		return true
	}
	return false
}
func idKey(id json.RawMessage) string {
	var s string
	if json.Unmarshal(id, &s) == nil {
		return "s:" + s
	}
	return "n:" + string(id)
}
func decode(raw []byte) (envelope, *rpcError) {
	var msg envelope
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return msg, &rpcError{-32700, "Parse error"}
	}
	if len(bytes.TrimSpace(raw)) == 0 || bytes.TrimSpace(raw)[0] != '{' || json.Unmarshal(raw, &msg) != nil || msg.JSONRPC != "2.0" || (len(msg.ID) > 0 && !validID(msg.ID)) {
		return envelope{}, &rpcError{-32600, "Invalid request"}
	}
	if msg.Method != "" {
		if msg.Result != nil || msg.Error != nil {
			return envelope{}, &rpcError{-32600, "Invalid request"}
		}
	} else if msg.ID == nil || (msg.Result == nil) == (msg.Error == nil) {
		return envelope{}, &rpcError{-32600, "Invalid request"}
	}
	return msg, nil
}
func raw(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
