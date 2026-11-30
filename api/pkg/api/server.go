// Package api is the REST + SSE front of the harness: it creates agents and
// sessions, takes messages, and serves the log and the token stream. It never
// runs the agent loop itself — a posted message is persisted and enqueued, and
// a worker picks it up. The log (common.EventPersistor/EventSource) is the
// source of truth; everything here is a read or a write of it.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// CancelNotifier tells a running worker that an arc was cancelled, so a run
// already inside a tool or a stream stops. RedisCancels satisfies it.
type CancelNotifier interface {
	NotifyCancel(ctx context.Context, ref common.ArcRef) error
}

// Catalog stores the API's own records: agent definitions and sessions. The
// event log is not here; it lives in the EventPersistor/EventSource.
type Catalog interface {
	CreateAgent(ctx context.Context, def AgentDef) error
	ListAgents(ctx context.Context) ([]AgentDef, error)
	GetAgent(ctx context.Context, name string) (*AgentDef, error)
	UpdateAgent(ctx context.Context, def AgentDef) error
	DeleteAgent(ctx context.Context, name string) error

	CreateSession(ctx context.Context, s Session) error
	ListSessions(ctx context.Context, agent string) ([]Session, error)
	GetSession(ctx context.Context, id string) (*Session, error)
	DeleteSession(ctx context.Context, id string) error
}

// Server wires the HTTP surface to the log, the queue and the catalogs. Every
// dependency is an interface from proto/common, so a host plugs in its own
// store, queue, catalog and brokers; the cmd/api binary is one wiring.
type Server struct {
	Persistor common.EventPersistor
	Source    common.EventSource
	Enqueuer  common.WorkEnqueuer
	Cancels   CancelNotifier
	Broker    common.TokenBroker

	// Hints wakes the stream endpoint when the log grows. Writers must go
	// through a persistor wrapped with common.PublishEvents(p, common.HintSink(Hints)).
	// Nil means the stream serves its initial read and token frames only —
	// no live log tail.
	Hints   common.EventHintBroker
	Catalog Catalog

	// Token is the bearer token callers must present. Empty disables auth —
	// for trusted networks only.
	Token string

	Logger *slog.Logger
}

// Handler returns the server's routes behind the auth middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/agents", s.createAgent)
	mux.HandleFunc("GET /api/v1/agents", s.listAgents)
	mux.HandleFunc("GET /api/v1/agents/{agent}", s.getAgent)
	mux.HandleFunc("PATCH /api/v1/agents/{agent}", s.updateAgent)
	mux.HandleFunc("DELETE /api/v1/agents/{agent}", s.deleteAgent)
	mux.HandleFunc("GET /api/v1/agents/{agent}/surface", s.agentSurface)

	mux.HandleFunc("POST /api/v1/sessions", s.createSession)
	mux.HandleFunc("GET /api/v1/sessions", s.listSessions)
	mux.HandleFunc("GET /api/v1/sessions/{sid}", s.getSession)
	mux.HandleFunc("DELETE /api/v1/sessions/{sid}", s.deleteSession)

	mux.HandleFunc("POST /api/v1/sessions/{sid}/messages", s.postMessage)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/messages", s.listMessages)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/transcript", s.transcript)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/events", s.listEvents)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/stream", s.stream)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/cancel", s.cancelArc)

	mux.HandleFunc("GET /api/v1/sessions/{sid}/interrupts", s.listInterrupts)
	mux.HandleFunc("POST /api/v1/interrupts/{iid}/answer", s.answerInterrupt)

	mux.HandleFunc("GET /api/v1/sessions/{sid}/tasks", s.listTasks)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/tasks/{tid}", s.getTask)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/tasks/{tid}/cancel", s.cancelTask)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/tasks/{tid}/input", s.provideTaskInput)

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	return s.auth(mux)
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Token != "" {
			want := "Bearer " + s.Token
			if r.Header.Get("Authorization") != want {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "missing or wrong bearer token"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger.With("component", "api")
	}
	return slog.Default()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}

func decodeJSON(r *http.Request, v any) error {
	return json.NewDecoder(r.Body).Decode(v)
}
