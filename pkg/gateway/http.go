package gateway

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	core "github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
)

type HTTP struct {
	Address string
	Token   string
	Webhook bool
}

func (g HTTP) Name() string {
	if g.Webhook {
		return "webhook"
	}
	return "http-sse"
}
func (g HTTP) Start(ctx context.Context, bus SessionIngress) error {
	handler, err := g.Handler(bus)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", g.Address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handler, ReadTimeout: 15 * time.Second, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	stopped := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(stopped)
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
		}
	})
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	err = server.Serve(listener)
	if !stop() {
		<-stopped
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (g HTTP) Handler(bus SessionIngress) (http.Handler, error) {
	if g.Token == "" || g.Address == "" {
		return nil, errors.New("HTTP gateway requires an address and bearer token")
	}
	mux := http.NewServeMux()
	if g.Webhook {
		mux.HandleFunc("POST /webhook/{session}", func(w http.ResponseWriter, r *http.Request) { submitHTTP(w, r, bus, true) })
	} else {
		mux.HandleFunc("POST /sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) { submitHTTP(w, r, bus, false) })
		mux.HandleFunc("GET /sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) { streamHTTP(w, r, bus) })
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(g.Token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}

func submitHTTP(w http.ResponseWriter, r *http.Request, bus SessionIngress, webhook bool) {
	var event Event
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128*1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&event); err != nil {
		http.Error(w, "invalid event", 400)
		return
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		http.Error(w, "invalid event", 400)
		return
	}
	if event.SessionID != "" && event.SessionID != r.PathValue("session") {
		http.Error(w, "invalid session", 400)
		return
	}
	event.SessionID = r.PathValue("session")
	if webhook && event.Kind == "" {
		event.Kind = core.EventUserMessage
	}
	if webhook && event.Kind != core.EventUserMessage {
		http.Error(w, "invalid webhook event", 400)
		return
	}
	err := bus.Submit(r.Context(), event)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusAccepted)
	case errors.Is(err, core.ErrInvalidEvent):
		http.Error(w, err.Error(), 400)
	case errors.Is(err, core.ErrSessionNotFound):
		http.Error(w, err.Error(), 404)
	case errors.Is(err, core.ErrSessionClosed), errors.Is(err, storage.ErrAssemblyConflict):
		http.Error(w, err.Error(), 409)
	case errors.Is(err, core.ErrQueueFull), errors.Is(err, core.ErrSessionLimit):
		http.Error(w, err.Error(), 429)
	case errors.Is(err, core.ErrUnavailable):
		http.Error(w, err.Error(), 503)
	default:
		http.Error(w, "session rejected event", 400)
	}
}

func streamHTTP(w http.ResponseWriter, r *http.Request, bus SessionIngress) {
	id := r.PathValue("session")
	if core.ValidateSessionID(id) != nil {
		http.Error(w, "invalid session", 400)
		return
	}
	var sub Subscription
	var err error
	if reliable, ok := bus.(interface {
		SubscribeReliable(context.Context, string) (Subscription, error)
	}); ok {
		sub, err = reliable.SubscribeReliable(r.Context(), id)
	} else {
		sub, err = bus.Subscribe(r.Context(), id)
	}
	if err != nil {
		http.Error(w, "subscription unavailable", 503)
		return
	}
	defer sub.Close()
	out := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	if _, err := io.WriteString(w, ": connected\n\n"); err != nil || out.Flush() != nil {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case frame, ok := <-sub.Frames():
			if !ok {
				return
			}
			data, err := json.Marshal(frame)
			if err != nil {
				return
			}
			_ = out.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err = fmt.Fprintf(w, "data: %s\n\n", data); err != nil || out.Flush() != nil {
				return
			}
		}
	}
}
