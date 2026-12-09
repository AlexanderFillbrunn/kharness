// Package api holds the wire types of the REST API module: what callers send
// and what the server sends back. The event log underneath is proto/pkg/events;
// these types are the HTTP surface on top of it.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// AgentRequest creates or replaces one agent definition: the typed
// catalog.AgentDefinition on the wire.
type AgentRequest = catalog.AgentDefinition

// AgentDTO is one agent definition as the API returns it.
type AgentDTO = catalog.AgentDefinition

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

	// Attachments are media sent with the message, base64-encoded. They are
	// stored server-side and the log carries references, never bytes.
	Attachments []AttachmentDTO `json:"attachments,omitempty"`
}

// AttachmentDTO is one media attachment of a message: raw bytes, base64.
type AttachmentDTO struct {
	Mime string `json:"mime"`
	Data string `json:"data"` // base64-encoded bytes
}

// DefaultMaxMediaBytes is the default cap for one attachment an ingress
// accepts. The limit belongs to the app serving the files — a store reached
// over the network may tolerate less (or more) than a local disk — so it sets
// its own; this is only the default.
const DefaultMaxMediaBytes = 10 << 20 // 10 MiB

// ValidateMediaIngest checks one attachment at an ingress, before any byte is
// stored: the mime must be one the model can be shown (image/*, audio/*),
// and the size within (0, maxBytes].
func ValidateMediaIngest(mime string, size, maxBytes int) error {
	if mime == "" {
		return errors.New("empty media mime")
	}
	if !strings.HasPrefix(mime, "image/") && !strings.HasPrefix(mime, "audio/") {
		return fmt.Errorf("media mime %q is neither an image nor audio", mime)
	}
	if size <= 0 {
		return errors.New("empty media item")
	}
	if size > maxBytes {
		return fmt.Errorf("media item of %d bytes exceeds the %d byte cap", size, maxBytes)
	}
	return nil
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
	ID           string              `json:"id"`
	ArcID        string              `json:"arc_id"`
	Seq          int                 `json:"seq"`
	Role         history.MessageRole `json:"role"` // USER | ASSISTANT
	Content      string              `json:"content"`
	Actor        users.Actor         `json:"actor"`
	OpenedByTask string              `json:"opened_by_task,omitempty"`
	TaskArcKind  history.TaskArcKind `json:"task_arc_kind,omitempty"` // ask | event | result, where opened_by_task is set

	// Attachments are the message's media refs; Content renders them as
	// placeholders. The bytes are served by
	// GET /api/v1/sessions/{sid}/media/{key}, never in this JSON.
	Attachments []events.MediaRef `json:"attachments,omitempty"`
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
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Status      events.TaskStatus `json:"status"`
	ExternalRef string            `json:"external_ref,omitempty"`
	Settled     bool              `json:"settled"`
	Actor       users.Actor       `json:"actor"`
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
