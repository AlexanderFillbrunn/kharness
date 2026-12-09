package common

import (
	"context"
)

// StreamToken is one piece of a reply as the model writes it, addressed well
// enough to route from another process.
type StreamToken struct {
	SessionID string `json:"session_id"`
	ArcID     string `json:"arc_id"`

	// MessageID is the assistant message that will record this reply. It is
	// minted before the model is called, so the tokens can name it.
	MessageID string `json:"message_id"`

	// Content is one piece of the reply.
	Content string `json:"content"`

	// Seq orders the tokens of one message; the end mark carries one past
	// the last streamed token.
	Seq int `json:"seq"`

	// End marks the end of the message's stream, on an empty-Content token
	// carrying one seq past the last streamed token. It records that the
	// stream ended; it says nothing about persistence — the ASSISTANT_MESSAGE
	// event in the log records the full text.
	End bool `json:"end,omitempty"`
}

// TokenSink takes a reply as it is written. It is a Sink[StreamToken]: it
// returns nothing, so a watcher cannot fail a run, and it must return
// promptly, since it is called from inside the model's stream.
//
// A token is not a record. It is lost on a dropped connection and never
// replayed, because the ASSISTANT_MESSAGE event behind it carries the same
// text and is in the log. So a subscriber treats streamed text as provisional:
// it replaces it with the recorded content when that event arrives, and
// discards it for an arc that ends without one.
type TokenSink = Sink[StreamToken]

// TokenBroker moves streamed tokens from the worker that produced them to
// listeners in another process (the API's stream endpoint, a UI). Tokens are
// ephemeral by design: they are never persisted, and a listener that misses
// them reads the ASSISTANT_MESSAGE event from the log instead.
type TokenBroker interface {
	// Publish hands one token to the broker. Publishing must not fail the
	// run that streamed it.
	Publish(ctx context.Context, tok StreamToken) error

	// Subscribe returns a channel of the tokens streamed for one session,
	// closed when the returned cancel func is called or ctx ends.
	Subscribe(ctx context.Context, sessionID string) (<-chan StreamToken, func(), error)
}

// MemTokenBroker, the in-memory TokenBroker, lives in the inmeminfra module,
// like every in-memory implementation of these contracts.
