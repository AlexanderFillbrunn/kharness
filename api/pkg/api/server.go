// Package api is the REST + SSE front of the harness: it creates agents and
// sessions, takes messages, and serves the log and the token stream. It never
// runs the agent loop itself — a posted message is persisted and enqueued, and
// a worker picks it up. The log (common.EventPersistor/EventSource) is the
// source of truth; everything here is a read or a write of it.
package api

import (
	"context"
	"encoding/json"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fmt"
	"log/slog"
	"net/http"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// CancelNotifier tells a running worker that an arc was cancelled, so a run
// already inside a tool or a stream stops. RedisCancels satisfies it.
type CancelNotifier interface {
	NotifyCancel(ctx context.Context, ref common.ArcRef) error
}

// AgentAccess decides which agent endpoints a server exposes. Agents may be
// provided by the backend and not be configurable at all via API.
type AgentAccess int

const (
	// AgentFull exposes all agent endpoints, including writes (the default).
	AgentFull AgentAccess = iota
	// AgentReadOnly exposes only the read agent endpoints.
	AgentReadOnly
	// AgentNone exposes no agent endpoints.
	AgentNone
)

// Server wires the HTTP surface to the log, the queue and the stores. Every
// dependency is an interface from proto/common or this package, so a host
// plugs in its own store, queue and brokers; the cmd/api binary is one
// wiring. The request handling is thin: handlers unwrap the request, call a
// function in service.go with the interfaces the server owns, and wrap the
// result.
type Server struct {
	Persistor common.EventPersistor
	Source    common.EventSource
	Enqueuer  common.WorkEnqueuer
	Cancels   CancelNotifier
	Agents    catalog.AgentStore
	Sessions  catalog.SessionStore

	// Media mints the session-scoped media stores messages' attachments are
	// written to, with the bare session ID as the namespace. Required for
	// posting messages with attachments.
	Media common.MediaStoreProvider

	// MaxAttachmentBytes caps one attachment posted to a session, enforced
	// before anything is stored. Zero uses apiproto.DefaultMaxMediaBytes. The
	// limit belongs to this app: a media backend reached over the network may
	// tolerate less (or more) than a local disk.
	MaxAttachmentBytes int

	// Hints wakes the stream endpoint when the log grows. Writers must go
	// through a persistor wrapped with common.PublishEvents(p, common.HintSink(Hints)).
	// Nil means the stream serves its initial read and token frames only —
	// no live log tail.
	Hints common.EventHintBroker

	// Broker carries ephemeral token deltas for ?tokens=true streams.
	Broker common.TokenBroker

	// AgentAccess decides which agent endpoints are registered. AgentFull by
	// default.
	AgentAccess AgentAccess

	// Token is the bearer token callers must present. Empty disables auth —
	// for trusted networks only.
	Token string

	// Identity extracts the actor a request acts as, from headers behind an
	// oauth2-proxy by default. The actor is written into sessions and events.
	// Nil means apiproto.HeaderIdentity with the default header names.
	Identity apiproto.IdentityExtractor

	// Hooks are the catalog lifecycle/authorization hooks. Nil means allow
	// (documented on catalog.Hooks); hook errors fail closed and denials write
	// nothing.
	Hooks catalog.Hooks

	Logger *slog.Logger
}

// maxAttachmentBytes is the ingest cap for attachments, defaulted when unset.
func (s *Server) maxAttachmentBytes() int {
	if s.MaxAttachmentBytes > 0 {
		return s.MaxAttachmentBytes
	}
	return apiproto.DefaultMaxMediaBytes
}

// identity returns the server's extractor, defaulting to header identity.
func (s *Server) identity() apiproto.IdentityExtractor {
	if s.Identity != nil {
		return s.Identity
	}
	return apiproto.HeaderIdentity{}
}

// actor extracts the request's actor; a missing identity is a 401 naming the
// expected headers.
func (s *Server) actor(w http.ResponseWriter, r *http.Request) (users.Actor, bool) {
	actor, err := s.identity().Extract(r)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, err.Error())
		return users.Actor{}, false
	}
	return actor, true
}

// Handler returns the server's routes behind the auth middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	if s.AgentAccess != AgentNone {
		mux.HandleFunc("GET /api/v1/agents", s.listAgents)
		mux.HandleFunc("GET /api/v1/agents/{agent}", s.getAgent)
		mux.HandleFunc("GET /api/v1/agents/{agent}/surface", s.agentSurface)
	}
	if s.AgentAccess == AgentFull {
		mux.HandleFunc("POST /api/v1/agents", s.createAgent)
		mux.HandleFunc("PATCH /api/v1/agents/{agent}", s.updateAgent)
		mux.HandleFunc("DELETE /api/v1/agents/{agent}", s.deleteAgent)
	}

	mux.HandleFunc("POST /api/v1/sessions", s.createSession)
	mux.HandleFunc("GET /api/v1/sessions", s.listSessions)
	mux.HandleFunc("GET /api/v1/sessions/{sid}", s.getSession)
	mux.HandleFunc("PATCH /api/v1/sessions/{sid}", s.updateSession)
	mux.HandleFunc("DELETE /api/v1/sessions/{sid}", s.deleteSession)

	mux.HandleFunc("POST /api/v1/sessions/{sid}/messages", s.postMessage)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/messages", s.listMessages)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/media/{key}", s.getMedia)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/transcript", s.transcript)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/fold", s.getFold)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/events", s.listEvents)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/stream", s.stream)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/cancel", s.cancelArc)

	mux.HandleFunc("GET /api/v1/sessions/{sid}/interrupts", s.listInterrupts)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/interrupts/{iid}/answer", s.answerInterrupt)

	mux.HandleFunc("GET /api/v1/sessions/{sid}/tasks", s.listTasks)
	mux.HandleFunc("GET /api/v1/sessions/{sid}/tasks/{tid}", s.getTask)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/tasks/{tid}/cancel", s.cancelTask)
	mux.HandleFunc("POST /api/v1/sessions/{sid}/tasks/{tid}/input", s.provideTaskInput)

	// Server-to-server: A2A agents POST push notifications here (the URL the
	// CLI's a2a_callback mode "api" advertises).
	mux.HandleFunc("POST /a2a/notify", s.a2aNotify)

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

// authorize consults the server's Hooks.Authorize for the op. A nil hook
// allows (documented on catalog.Hooks); a denial maps to catalog.ErrForbidden
// with the hook's reason, and a hook error fails closed as an error — in both
// cases the caller must not proceed, and nothing is written.
func (s *Server) authorize(ctx context.Context, actor users.Actor, op catalog.Op, target any) error {
	if s.Hooks.Authorize == nil {
		return nil
	}
	d, err := s.Hooks.Authorize(ctx, catalog.AuthorizeRequest{Actor: actor, Op: op, Target: target})
	if err != nil {
		return err
	}
	if !d.Allow {
		return fmt.Errorf("%w: %s", catalog.ErrForbidden, d.Reason)
	}
	return nil
}

// beforeChange applies a Before* hook result to the record (a *catalog.Session
// or *catalog.AgentDefinition): a block is ErrForbidden with the reason, a hook error
// fails closed, and Set replaces the record's fields (a session's Actor is
// always restored from origActor — the actor is not hook-mutable).
func beforeChange(record any, origActor users.Actor, ch catalog.Change, err error) error {
	if err != nil {
		return err
	}
	if err := ch.Validate(); err != nil {
		return err
	}
	if ch.Block {
		return fmt.Errorf("%w: %s", catalog.ErrForbidden, ch.Reason)
	}
	if ch.Set != nil {
		blob, merr := json.Marshal(ch.Set)
		if merr != nil {
			return merr
		}
		if uerr := json.Unmarshal(blob, record); uerr != nil {
			return fmt.Errorf("catalog: hook Set does not decode into the record: %w", uerr)
		}
		if sess, ok := record.(*catalog.Session); ok {
			sess.Actor = origActor
		}
	}
	return nil
}
