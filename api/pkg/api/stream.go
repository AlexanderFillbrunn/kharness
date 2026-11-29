package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	apiproto "fillbrunn.ai/kube-agent/proto/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// stream serves GET /api/v1/sessions/{sid}/stream: an SSE tail of the session
// log, plus token deltas when ?tokens=true and a broker is wired. Frames:
//
//	event: log            a persisted event; the SSE id is its seq (Last-Event-ID resumes)
//	event: token          an ephemeral streamed delta (never persisted)
//	event: message_start  first token of a reply
//	event: message_end    empty token, or the ASSISTANT_MESSAGE event
//
// ?after=<seq> starts after that seq (default 0: the whole log, then live).
// ?arc=<id> narrows log frames to one arc's events.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	after, _ := strconv.Atoi(r.URL.Query().Get("after"))
	arc := r.URL.Query().Get("arc")
	s.streamFrom(w, r, sid, after, r.URL.Query().Get("tokens") == "true", arc, "")
}

// streamArc streams one arc after its opening message was posted, ending when
// the arc closes — the POST /messages SSE form.
func (s *Server) streamArc(w http.ResponseWriter, r *http.Request, sid string, after int, arc string) {
	s.streamFrom(w, r, sid, after, r.URL.Query().Get("tokens") == "true", arc, arc)
}

func (s *Server) streamFrom(w http.ResponseWriter, r *http.Request, sid string, after int, tokens bool, arcFilter, closeOnArc string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	frame := func(event, id string, data any) {
		raw, err := json.Marshal(data)
		if err != nil {
			return
		}
		fmt.Fprintf(w, "event: %s\n", event)
		if id != "" {
			fmt.Fprintf(w, "id: %s\n", id)
		}
		fmt.Fprintf(w, "data: %s\n\n", raw)
		flusher.Flush()
	}

	ctx := r.Context()
	last := after
	seenMessages := map[string]bool{}
	ended := map[string]bool{}

	var tokCh <-chan common.StreamToken
	var cancelTokens func()
	if tokens && s.Broker != nil {
		ch, cancel, err := s.Broker.Subscribe(ctx, sid)
		if err == nil {
			tokCh, cancelTokens = ch, cancel
			defer cancelTokens()
		}
	}

	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case <-poll.C:
			_, evs, err := s.Source.GetEventsForSession(ctx, sid, common.ReadOptions{})
			if err != nil {
				continue
			}
			for _, ev := range evs {
				if ev.Seq <= last {
					continue
				}
				last = ev.Seq
				if arcFilter != "" && (ev.CorrelationID == nil || *ev.CorrelationID != arcFilter) &&
					ev.Typ != events.ArcClosedEventType {
					// keep session-level records visible; arc filter applies to correlated events
					if ev.CorrelationID != nil {
						continue
					}
				}
				frame("log", strconv.Itoa(ev.Seq), ev)
				if ev.Typ == events.AssistantMessageEventType {
					frame("message_end", strconv.Itoa(ev.Seq), map[string]any{"message_id": ev.ID})
					ended[ev.ID] = true
				}
				if closeOnArc != "" && ev.Typ == events.ArcClosedEventType && ev.CorrelationID != nil && *ev.CorrelationID == closeOnArc {
					frame("done", strconv.Itoa(ev.Seq), map[string]any{"arc": closeOnArc})
					return
				}
			}
		case tok, ok := <-tokCh:
			if !ok {
				tokCh = nil
				continue
			}
			if arcFilter != "" && tok.ArcID != arcFilter {
				continue
			}
			frame("token", "", tok)
			if tok.Content == "" {
				frame("message_end", "", map[string]any{"message_id": tok.MessageID})
				ended[tok.MessageID] = true
			} else if !seenMessages[tok.MessageID] {
				seenMessages[tok.MessageID] = true
				frame("message_start", "", map[string]any{"message_id": tok.MessageID, "arc_id": tok.ArcID})
			}
		}
	}
}

var _ = apiproto.StreamFrame{}
