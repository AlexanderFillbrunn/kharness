package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// streamPageSize caps one log read behind a hint, so a burst of events is
// framed in pages instead of one unbounded read.
const streamPageSize = 500

// stream serves GET /api/v1/sessions/{sid}/stream: an SSE tail of the session
// log, plus token deltas when ?tokens=true and a broker is wired. Frames:
//
//	event: log            a persisted event; the SSE id is its seq (Last-Event-ID resumes)
//	event: token          an ephemeral streamed delta (never persisted)
//	event: message_start  first token of a reply
//	event: message_end    the end-mark token (End set, empty content), or the ASSISTANT_MESSAGE event
//
// ?after=<seq> starts after that seq (default 0: the whole log, then live);
// the Last-Event-ID header is honored the same way, so a reconnect resumes.
// ?arc=<id> narrows log frames to one arc's events.
//
// There is no polling: the stream does one initial read, then wakes only on
// event hints (Server.Hints) and tokens (Server.Broker), plus a 15s ping
// keepalive that carries no query. A lost hint costs nothing — the client
// re-reads by seq on reconnect or via GET /events?after=.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	// Seqs start at 0, so an absent after means -1 (the whole log); an
	// explicit after=0 means above the first event.
	after := -1
	if q := r.URL.Query().Get("after"); q != "" {
		after, _ = strconv.Atoi(q)
	} else if h := r.Header.Get("Last-Event-ID"); h != "" {
		after, _ = strconv.Atoi(h)
	}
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
	// seenMessages tracks which streamed messages already got their
	// message_start frame. Entries are pruned when a message completes (its
	// End token or its persisted ASSISTANT_MESSAGE), so the map holds only
	// in-flight messages instead of growing for the connection's lifetime.
	seenMessages := map[string]bool{}

	// drain frames every event above last, in pages, and advances last.
	drain := func() {
		for {
			_, evs, err := s.Source.GetEventsForSession(ctx, sid, common.ReadOptions{After: last, Limit: streamPageSize})
			if err != nil {
				s.logger().WarnContext(ctx, "stream read failed, waiting for the next hint", "session", sid, "error", err)
				return
			}
			if len(evs) == 0 {
				return
			}
			for _, ev := range evs {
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
					delete(seenMessages, ev.ID)
				}
				if closeOnArc != "" && ev.Typ == events.ArcClosedEventType && ev.CorrelationID != nil && *ev.CorrelationID == closeOnArc {
					frame("done", strconv.Itoa(ev.Seq), map[string]any{"arc": closeOnArc})
					return
				}
			}
			if len(evs) < streamPageSize {
				return
			}
		}
	}
	// Subscribe before the initial read: a token or hint published while the
	// drain runs is queued on the subscription's channel instead of being sent
	// to nobody — brokers do not replay, so a subscribe after the drain loses
	// everything published in between.
	var hintCh <-chan common.EventHint
	if s.Hints != nil {
		ch, cancel, err := s.Hints.Subscribe(ctx, sid)
		if err == nil {
			hintCh = ch
			defer cancel()
		} else {
			s.logger().WarnContext(ctx, "hint subscribe failed, the log tail is frozen", "session", sid, "error", err)
		}
	}

	var tokCh <-chan common.StreamToken
	var cancelTokens func()
	if tokens && s.Broker != nil {
		ch, cancel, err := s.Broker.Subscribe(ctx, sid)
		if err == nil {
			tokCh, cancelTokens = ch, cancel
			defer cancelTokens()
		}
	}

	drain() // initial read: everything up to now

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case h, ok := <-hintCh:
			if !ok {
				hintCh = nil
				continue
			}
			if h.SessionID == sid && h.LastSeq > last {
				drain()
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
			if tok.End {
				frame("message_end", "", map[string]any{"message_id": tok.MessageID})
				delete(seenMessages, tok.MessageID)
			} else if !seenMessages[tok.MessageID] {
				seenMessages[tok.MessageID] = true
				frame("message_start", "", map[string]any{"message_id": tok.MessageID, "arc_id": tok.ArcID})
			}
		}
	}
}

var _ = apiproto.StreamFrame{}
