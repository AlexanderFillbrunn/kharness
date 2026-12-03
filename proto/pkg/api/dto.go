// Package api holds the wire types of the REST API module: what callers send
// and what the server sends back. The event log underneath is proto/pkg/events;
// these types are the HTTP surface on top of it.
package api

import (
	"encoding/json"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// AgentRequest creates or replaces one agent definition.
type AgentRequest struct {
	Name         string `json:"name"`
	Description  string `json:"description,omitempty"`
	SystemPrompt string `json:"system_prompt,omitempty"`
	// Config is the agent's own settings — budgets, model, sources such as
	// MCP servers and A2A agents — kept opaque by the API.
	Config json.RawMessage `json:"config,omitempty"`
	// Data is the overflow channel for custom agent-table columns; the API
	// passes it through untouched.
	Data map[string]any `json:"data,omitempty"`
}

// AgentDTO is one agent definition as the API returns it.
type AgentDTO struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	SystemPrompt string          `json:"system_prompt,omitempty"`
	Config       json.RawMessage `json:"config,omitempty"`
	Data         map[string]any  `json:"data,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

// CreateSessionRequest opens a session: one conversation with one agent.
// The actor is not in the body — it comes from the server's
// IdentityExtractor (headers behind an oauth2-proxy by default). Modes is
// optional; nil opens the session with history.DefaultModes().
type CreateSessionRequest struct {
	Agent string         `json:"agent"`
	Modes *history.Modes `json:"modes,omitempty"`
}

// SessionDTO is one session as the API returns it.
type SessionDTO struct {
	ID       string         `json:"id"`
	Agent    string         `json:"agent"`
	Actor    users.Actor    `json:"actor"`
	Modes    history.Modes  `json:"modes"`
	Data     map[string]any `json:"data,omitempty"`
	OpenedAt time.Time      `json:"opened_at"`
}

// UpdateSessionRequest changes a session's mutable fields: modes and the
// Data overflow map. Agent and actor are not changeable here.
type UpdateSessionRequest struct {
	Modes *history.Modes `json:"modes,omitempty"`
	Data  map[string]any `json:"data,omitempty"`
}

// SendMessageRequest posts one user message. Every user message opens a new
// arc; the arc ID is minted by the server and returned in the response, never
// chosen by the client.
type SendMessageRequest struct {
	Content string `json:"content"`
}

// SendMessageResponse acknowledges a posted message: the opening event's ID,
// the arc it opened, and the seq the work item was enqueued with.
type SendMessageResponse struct {
	MessageID  string `json:"message_id"`
	ArcID      string `json:"arc_id"`
	TriggerSeq int    `json:"trigger_seq"`
}

// MessageDTO is one message of a session, user- or task-opened.
type MessageDTO struct {
	ID           string      `json:"id"`
	ArcID        string      `json:"arc_id"`
	Seq          int         `json:"seq"`
	Role         string      `json:"role"` // user | assistant
	Content      string      `json:"content"`
	Actor        users.Actor `json:"actor"`
	OpenedByTask string      `json:"opened_by_task,omitempty"`
}

// CancelRequest withdraws an arc: Arc names it, empty means the session's
// open arc.
type CancelRequest struct {
	Arc    string `json:"arc,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// AnswerInterruptRequest answers a pending interrupt.
type AnswerInterruptRequest struct {
	Response   any  `json:"response"`
	IsRejected bool `json:"is_rejected,omitempty"`
}

// ProvideTaskInputRequest answers a task that is waiting for input.
type ProvideTaskInputRequest struct {
	RequestID string `json:"request_id"`
	Input     string `json:"input"`
}

// TaskDTO is one async task of a session as the API returns it.
type TaskDTO struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Status      string      `json:"status"`
	ExternalRef string      `json:"external_ref,omitempty"`
	Settled     bool        `json:"settled"`
	Actor       users.Actor `json:"actor"`
}

// InterruptDTO is one pending interrupt of a session.
type InterruptDTO struct {
	ID          string `json:"id"`
	ArcID       string `json:"arc_id"`
	CausationID string `json:"causation_id,omitempty"`
	Reason      string `json:"reason"`
}

// StreamFrame is one SSE frame of GET /api/v1/sessions/{sid}/stream.
// Event is one of: log (a persisted event, ID carries its seq for
// Last-Event-ID resume), token (an ephemeral streamed delta), message_start,
// message_end.
type StreamFrame struct {
	Event string          `json:"event"`
	ID    string          `json:"id,omitempty"`
	Data  json.RawMessage `json:"data"`
}
