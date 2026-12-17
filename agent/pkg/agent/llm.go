package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// LLMOptions holds information for an LLM to control how new prompts are handled.
type LLMOptions struct {
	SystemPrompt string
	Tools        ToolSet

	// TopLevelToolNames names the tools of the request's top-level array, sorted: Tools
	// holds every definition (top-level and activated deferred), and a provider
	// with a native additional-tools channel sends only the TopLevelToolNames tools in
	// its tools array, declaring the activated ones as per-activation items in
	// the transcript, so the array's prefix stays stable. Single-array
	// providers send all of Tools.
	TopLevelToolNames []string

	// Media resolves the media references a transcript carries, for an encoder
	// that sends content parts. It is the run's session-scoped store, minted
	// by the worker from the MediaStoreProvider; a call with media parts and
	// a nil Media is an error, never a silent drop.
	Media common.MediaStore
}

// LLMError is a provider's complaint about a request, typed: the status, the
// type, the code and the message the provider gave. A rejection of an
// over-budget transcript arrives as a *ContextOverflowError carrying these
// fields — the vendor classifies, from its own fields, never from the status
// alone.
type LLMError struct {
	// Status is the HTTP status the error arrived with, or 200 where the
	// provider sent an error object inside an otherwise successful stream.
	Status  int
	Type    string
	Code    string
	Message string
}

func (e *LLMError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("llm: %d %s %s: %s", e.Status, e.Type, e.Code, e.Message)
	}
	return fmt.Sprintf("llm: %s %s: %s", e.Type, e.Code, e.Message)
}

// ContextOverflowError is a provider rejection the vendor recognises as the
// context budget: the typed complaint, plus the stop reason where the whole
// signal was a reply that ended early on a length stop. Response and
// StreamResponse return it as the error — never a bare error the caller has
// to classify — and StreamResponse may return a non-nil response alongside
// it, the partial reply the provider produced before stopping.
type ContextOverflowError struct {
	LLMError

	// StopReason is set where the rejection is a final length stop on an
	// otherwise successful reply; the LLMError fields are zero then.
	StopReason string
}

func (e *ContextOverflowError) Error() string {
	if e.StopReason != "" {
		return fmt.Sprintf("llm: the provider ended the reply early on a length stop: %s", e.StopReason)
	}
	return e.LLMError.Error()
}

// Unwrap exposes the provider's typed complaint underneath.
func (e *ContextOverflowError) Unwrap() error { return &e.LLMError }

// LLMResponse is one reply from a model: what it said and the calls it asked
// for. The agent turns it into events.
type LLMResponse struct {
	// VendorID is the provider's own identifier for the message, where the
	// provider issues one.
	VendorID *string

	// ModelID is the model that produced the reply, as the provider reports
	// it, which need not be the model that was asked for.
	ModelID string

	Content string

	// Reasoning is the provider's record of how the model reached this reply,
	// opaque bytes to be handed back verbatim, and nil where the provider
	// returns none.
	Reasoning []byte

	// Usage is what the reply cost. It is nil where the provider reported
	// nothing, which is not the same as zero.
	Usage *events.TokenUsage

	// StopReason is why the provider ended the reply, in the provider's own
	// vocabulary. A final length stop is reported as a *ContextOverflowError
	// alongside the reply rather than left for the caller to classify; an
	// output-limit stop never is.
	StopReason string

	ToolCalls []LLMToolCall
}

// LLMToolCall is one call a reply requested, under the provider's own ID.
type LLMToolCall struct {
	VendorID string
	ToolName string
	Args     any
}

// LLM is one model: the client that answers over a transcript. The transcript
// handed in is already projected by the caller: an LLM encodes what it is
// given into the provider's wire format and calls the provider, and never
// sees the log. Projecting is a pure function of the history, and it lives
// in pkg/history with the agent that runs it.
type LLM interface {
	// Capabilities returns the effective capability set of this client: the
	// wire baseline merged with the API's and the model's declared
	// capabilities at construction, stamped by the resolver.
	Capabilities() Capabilities

	// StreamResponse and Response return a *ContextOverflowError where the
	// provider rejects the transcript as over budget. Where the signal was a
	// final length stop, StreamResponse returns the partial reply non-nil
	// alongside the error. The classification is the vendor's, made where the
	// provider's own fields are read — a status with a context code, a 413, a
	// message pattern where no code exists, an error object inside a 200
	// stream, a final length stop — never the status alone, never an
	// output-limit stop. A vendor with no reliable signal returns no
	// ContextOverflowError at all.
	StreamResponse(ctx context.Context, transcript *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error)
	Response(ctx context.Context, transcript *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error)
}

// llmStep projects the arc so far and calls the LLM with the transcript, then
// records what it replied.
func (a AgentLoop) llmStep(ctx context.Context, state *agentState) error {
	// The message is named before the model is called rather than when the
	// reply is written, because the text being streamed has to say which
	// message will record it.
	messageID := common.NewEventID()

	// The projection happens here rather than inside the model client: it is
	// a pure function of the log, and the LLM only encodes what it is handed.
	// The arc being worked is the projection's target.
	transcript, err := state.history.Project(state.arc.ID, state.modes, a.config.projectionOptions())
	if err != nil {
		return fmt.Errorf("project arc %s: %w", state.arc.ID, err)
	}
	// The effective capabilities of this run's model: the resolver stamped
	// the model's declared facts onto the client at construction, so the
	// client's own defaults are the effective set.
	caps := state.llm.Capabilities()
	requestTools, topLevel := a.requestTools(state)
	var toolList []*Tool
	if caps.SupportsTools() {
		toolList = requestTools.All()
	} else {
		// A model that accepts no tools array is offered none, rather than
		// failing on the first request.
		topLevel = nil
	}
	req := AssistantRequest{
		ArcID:           state.arc.ID,
		Modes:           state.modes,
		SystemPrompt:    a.systemPrompt,
		Transcript:      transcript,
		Tools:           toolList,
		EstimatedTokens: state.history.EstimateArc(state.arc),
	}
	// BeforeAssistant may reshape the request — its changes reach only this
	// call, never the log — or replace the model entirely with a reply of its
	// own, which is recorded like any other.
	req, tools, shortCircuit, herr := applyBeforeAssistant(ctx, req, toolList, state)
	if herr != nil {
		return herr
	}
	if shortCircuit != nil {
		return a.recordResponse(ctx, shortCircuit, messageID, state)
	}
	state.logger.DebugContext(ctx, "calling model",
		"message", messageID, "estimated_tokens", req.EstimatedTokens, "tools", len(tools))
	sink, endMessage := state.tokenStream(messageID)
	response, err := state.llm.StreamResponse(ctx, req.Transcript, &LLMOptions{
		SystemPrompt:      req.SystemPrompt,
		Tools:             NewToolSet(tools),
		TopLevelToolNames: topLevel,
	}, sink)
	// The stream has ended however the call ended — success, partial reply,
	// or error — so the end mark goes out now. It says the stream ended and
	// nothing about what the log recorded.
	endMessage()
	// A rejection the provider recognises as over budget is recovered, not
	// recorded as a failure: the non-fatal Error, the request and the
	// suspension say what happened. A partial reply that came with it — a
	// length stop — is recorded first, so the log holds what the model said.
	var overflow *ContextOverflowError
	if errors.As(err, &overflow) {
		state.logger.WarnContext(ctx, "the provider rejected the transcript as over budget, recovering via compaction", "error", err)
		if response != nil {
			if rerr := a.recordResponse(ctx, response, messageID, state); rerr != nil {
				return rerr
			}
		}
		return a.recoverOverflow(ctx, state, overflow.Error())
	}
	if err != nil {
		state.logger.ErrorContext(ctx, "model call failed", "message", messageID, "error", err)
		return fmt.Errorf("error calling LLM: %w", err)
	}
	state.logger.DebugContext(ctx, "model replied",
		"message", messageID, "model", response.ModelID, "stop_reason", response.StopReason,
		"tool_calls", len(response.ToolCalls), "usage", usageAttrs(response.Usage))
	if err := a.recordResponse(ctx, response, messageID, state); err != nil {
		return err
	}
	return nil
}

// usageAttrs renders a reply's token cost as a log attribute, without the
// content the tokens were spent on.
func usageAttrs(usage *events.TokenUsage) slog.Attr {
	if usage == nil {
		return slog.Any("usage", nil)
	}
	return slog.Group("usage",
		slog.Int("input", usage.Input),
		slog.Int("cached_input", usage.CachedInput),
		slog.Int("output", usage.Output),
	)
}

// tokenStream wraps the run's token sink for one reply: every token is
// labelled with the message that will record it, and the returned end
// function emits the end-of-message mark (empty content, End set, one seq
// past the last streamed token), so a watcher sees message boundaries
// without new event types. The mark is a stream-level signal only: the
// ASSISTANT_MESSAGE event remains the authoritative record of the reply.
//
// A run nobody is watching discards everything, and the watcher's error is
// dropped rather than returned: a screen cannot fail a run.
//
// The provider is handed a plain common.Sink[Token], so no LLM
// implementation learns what an arc or a message is; the message ID is
// stamped here, where the run knows it.
func (s *agentState) tokenStream(messageID string) (common.Sink[Token], func()) {
	last := 0
	sink := common.SinkFromFunc(func(ctx context.Context, toks ...Token) {
		if s.tokens != nil {
			for _, tok := range toks {
				last = tok.Seq
				s.tokens.Consume(ctx, Token{MessageID: messageID, Content: tok.Content, Seq: tok.Seq, End: tok.End})
			}
		}
	})
	return sink, func() {
		if s.tokens != nil {
			s.tokens.Consume(context.Background(), Token{MessageID: messageID, Seq: last + 1, End: true})
		}
	}
}

// recordResponse writes a reply to the log: the message and one event per call
// it requested, in one write.
//
// They go together because a log holding the message alone reads as an answer
// the model never gave, and the next run closes the arc on it. The message ID
// is the one llmStep minted before the call rather than one read back, since
// the calls have to name it before any of them is written and the tokens had
// to name it before that.
func (a AgentLoop) recordResponse(ctx context.Context, response *LLMResponse, messageID string, state *agentState) error {
	reply := AssistantReply{
		ArcID:     state.arc.ID,
		MessageID: messageID,
		VendorID:  response.VendorID,
		ModelID:   response.ModelID,
		Content:   response.Content,
		Reasoning: response.Reasoning,
		Usage:     response.Usage,
		ToolCalls: response.ToolCalls,
	}
	// AfterAssistant sees the reply before anything is persisted, so its
	// changes are what lands in the log — which may deviate from what was
	// streamed to watchers. Abort vetoes the reply and fails the run.
	reply, err := applyAfterAssistant(ctx, reply, state)
	if err != nil {
		return err
	}

	batch := make([]*events.Event, 0, len(reply.ToolCalls)+1)
	batch = append(batch, &events.Event{
		ID:            messageID,
		Typ:           events.AssistantMessageEventType,
		CorrelationID: &state.arc.ID,
		Payload: events.AssistantMessagePayload{
			VendorID:  reply.VendorID,
			ModelID:   reply.ModelID,
			Content:   reply.Content,
			Reasoning: reply.Reasoning,
			Usage:     reply.Usage,
		},
	})
	for _, call := range reply.ToolCalls {
		// A call that starts a task is recorded as the task's invoke, not as a
		// tool call: the invoke carries the request, the launch-result event written at
		// launch carries the outcome, and the projection renders the call and
		// its result to the model from the two.
		if a.operation(call.ToolName) == opStart {
			kind := taskKindOf(call.ToolName)
			payload := events.AsyncTaskInvokePayload{
				MessageID: messageID,
				TaskName:  kind,
				Args:      call.Args,
				Actor:     taskActor(state.arc),
			}
			// The task kind's InResult trail settings ride on the invoke, so
			// the fold carries them on the task record. Zero trail is unset
			// and folds as the whole trail.
			if task, ok := a.getTask(kind); ok {
				payload.InResultTrail = task.InResultTrail
				payload.InResultTrailChars = task.InResultTrailChars
				payload.InResultTrailHeader = task.InResultTrailHeader
			}
			invoke := &events.Event{
				ID:            common.NewEventID(),
				Typ:           events.AsyncTaskInvokeEventType,
				CorrelationID: &state.arc.ID,
				Payload:       payload,
			}
			invoke.Actor = taskActor(state.arc)
			batch = append(batch, invoke)
			continue
		}
		batch = append(batch, &events.Event{
			Typ:           events.ToolCallEventType,
			CorrelationID: &state.arc.ID,
			Payload: events.ToolCallPayload{
				MessageID: messageID,
				VendorID:  call.VendorID,
				ToolName:  call.ToolName,
				Args:      call.Args,
			},
		})
	}

	_, err = a.persistAndFold(ctx, state, batch...)
	return err
}
