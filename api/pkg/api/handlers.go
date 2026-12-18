package api

import (
	"errors"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func sessionDTO(s catalog.Session) apiproto.SessionDTO {
	return apiproto.SessionDTO{ID: s.ID, Agent: s.Agent, Actor: s.Actor, Modes: s.Modes, Data: s.Data, OpenedAt: s.OpenedAt}
}

// writeHookErr maps a hook failure: a denial is 403, anything else 500. Both
// mean the operation did not happen and nothing was written.
func writeHookErr(w http.ResponseWriter, err error) {
	if errors.Is(err, catalog.ErrForbidden) {
		writeErr(w, http.StatusForbidden, err.Error())
		return
	}
	writeErr(w, http.StatusInternalServerError, err.Error())
}

func (s *Server) sessionOr404(w http.ResponseWriter, r *http.Request, sid string) *catalog.Session {
	sess, err := s.Sessions.GetSession(r.Context(), sid)
	if errors.Is(err, catalog.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "no session "+sid)
		return nil
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return nil
	}
	return sess
}

// --- agents ---

func agentDTO(a catalog.AgentDefinition) apiproto.AgentDTO {
	return apiproto.AgentDTO(a)
}

func (s *Server) createAgent(w http.ResponseWriter, r *http.Request) {
	var req apiproto.AgentRequest
	if err := decodeJSON(r, &req); err != nil || req.Name == "" {
		writeErr(w, http.StatusBadRequest, "a JSON body with a name is required")
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentManage, req.Name); err != nil {
		writeHookErr(w, err)
		return
	}
	def := catalog.AgentDefinition(req)
	if s.Hooks.BeforeAgentCreate != nil {
		ch, err := s.Hooks.BeforeAgentCreate(r.Context(), &def)
		if err := beforeChange(&def, users.Actor{}, ch, err); err != nil {
			writeHookErr(w, err)
			return
		}
	}
	if err := s.Agents.CreateAgent(r.Context(), def); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Hooks.AfterAgentCreate != nil {
		s.Hooks.AfterAgentCreate(r.Context(), &def)
	}
	created, _ := s.Agents.GetAgent(r.Context(), req.Name)
	writeJSON(w, http.StatusCreated, agentDTO(*created))
}

func (s *Server) listAgents(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentRead, ""); err != nil {
		writeHookErr(w, err)
		return
	}
	agents, err := s.Agents.ListAgents(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]apiproto.AgentDTO, 0, len(agents))
	for _, a := range agents {
		out = append(out, agentDTO(a))
	}
	writeJSON(w, http.StatusOK, map[string]any{"agents": out})
}

func (s *Server) getAgent(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentRead, r.PathValue("agent")); err != nil {
		writeHookErr(w, err)
		return
	}
	a, err := s.Agents.GetAgent(r.Context(), r.PathValue("agent"))
	if errors.Is(err, catalog.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "no such agent")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, agentDTO(*a))
}

func (s *Server) updateAgent(w http.ResponseWriter, r *http.Request) {
	var req apiproto.AgentRequest
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "a JSON body is required")
		return
	}
	req.Name = r.PathValue("agent")
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentManage, req.Name); err != nil {
		writeHookErr(w, err)
		return
	}
	def := catalog.AgentDefinition(req)
	if s.Hooks.BeforeAgentUpdate != nil {
		ch, err := s.Hooks.BeforeAgentUpdate(r.Context(), &def)
		if err := beforeChange(&def, users.Actor{}, ch, err); err != nil {
			writeHookErr(w, err)
			return
		}
	}
	if err := s.Agents.UpdateAgent(r.Context(), def); err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such agent")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Hooks.AfterAgentUpdate != nil {
		s.Hooks.AfterAgentUpdate(r.Context(), &def)
	}
	updated, _ := s.Agents.GetAgent(r.Context(), req.Name)
	writeJSON(w, http.StatusOK, agentDTO(*updated))
}

func (s *Server) deleteAgent(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentManage, r.PathValue("agent")); err != nil {
		writeHookErr(w, err)
		return
	}
	if s.Hooks.BeforeAgentDelete != nil {
		ch, err := s.Hooks.BeforeAgentDelete(r.Context(), r.PathValue("agent"))
		if err != nil {
			writeHookErr(w, err)
			return
		}
		if err := ch.Validate(); err != nil {
			writeHookErr(w, err)
			return
		}
		if ch.Block {
			writeHookErr(w, fmt.Errorf("%w: %s", catalog.ErrForbidden, ch.Reason))
			return
		}
	}
	if err := s.Agents.DeleteAgent(r.Context(), r.PathValue("agent")); err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such agent")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Hooks.AfterAgentDelete != nil {
		s.Hooks.AfterAgentDelete(r.Context(), r.PathValue("agent"))
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": r.PathValue("agent")})
}

// agentSurface returns the agent's declared tool/task surface. Resolving MCP
// servers and A2A cards into live tools happens in the worker; the API returns
// the declared config.
func (s *Server) agentSurface(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpAgentRead, r.PathValue("agent")); err != nil {
		writeHookErr(w, err)
		return
	}
	a, err := s.Agents.GetAgent(r.Context(), r.PathValue("agent"))
	if errors.Is(err, catalog.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "no such agent")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, agentDTO(*a))
}

// --- sessions ---

func (s *Server) createSession(w http.ResponseWriter, r *http.Request) {
	var req apiproto.CreateSessionRequest
	if err := decodeJSON(r, &req); err != nil || req.Agent == "" {
		writeErr(w, http.StatusBadRequest, "a JSON body with an agent is required")
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	sess, err := openSession(r.Context(), s.Agents, s.Sessions, s.Hooks, req.Agent, actor, req.Modes)
	if errors.Is(err, catalog.ErrNotFound) {
		writeErr(w, http.StatusBadRequest, "no such agent "+req.Agent)
		return
	}
	if err != nil {
		writeHookErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sessionDTO(*sess))
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	sessions, err := s.Sessions.ListSessions(r.Context(), r.URL.Query().Get("agent"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]apiproto.SessionDTO, 0, len(sessions))
	for _, sess := range sessions {
		sess := sess
		if err := s.authorize(r.Context(), actor, catalog.OpSessionRead, &sess); err != nil {
			continue // denied reads are omitted, not an error
		}
		out = append(out, sessionDTO(sess))
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": out})
}

func (s *Server) getSession(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionRead, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sessionDTO(*sess))
}

// updateSession applies a PATCH: modes and data, gated by OpSessionUpdate and
// the Before/AfterSessionUpdate hooks. Note that modes are meant to be fixed
// at session creation — changing them mid-session does not re-project the
// transcripts of earlier arcs.
func (s *Server) updateSession(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionUpdate, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	var req apiproto.UpdateSessionRequest
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "a JSON body is required")
		return
	}
	upd := *sess
	if req.Modes != nil {
		upd.Modes = *req.Modes
	}
	if req.Data != nil {
		merged, err := catalog.MergeData(upd.Data, req.Data)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		upd.Data = merged
	}
	if s.Hooks.BeforeSessionUpdate != nil {
		ch, err := s.Hooks.BeforeSessionUpdate(r.Context(), &upd)
		if err := beforeChange(&upd, sess.Actor, ch, err); err != nil {
			writeHookErr(w, err)
			return
		}
	}
	if err := s.Sessions.UpdateSession(r.Context(), upd); err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such session")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Hooks.AfterSessionUpdate != nil {
		s.Hooks.AfterSessionUpdate(r.Context(), &upd)
	}
	updated, _ := s.Sessions.GetSession(r.Context(), upd.ID)
	writeJSON(w, http.StatusOK, sessionDTO(*updated))
}

func (s *Server) deleteSession(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionDelete, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	if s.Hooks.BeforeSessionDelete != nil {
		ch, err := s.Hooks.BeforeSessionDelete(r.Context(), sess)
		if err := beforeChange(sess, sess.Actor, ch, err); err != nil {
			writeHookErr(w, err)
			return
		}
	}
	if err := s.Sessions.DeleteSession(r.Context(), sess.ID); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Hooks.AfterSessionDelete != nil {
		s.Hooks.AfterSessionDelete(r.Context(), sess.ID)
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": sess.ID})
}

// --- messages ---

// postMessage opens an arc with the message and enqueues it for a worker. With
// Accept: text/event-stream the response is the arc's stream instead of a JSON
// ack.
func (s *Server) postMessage(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionMessage, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	var req apiproto.SendMessageRequest
	if err := decodeJSON(r, &req); err != nil || (strings.TrimSpace(req.Content) == "" && len(req.Attachments) == 0) {
		writeErr(w, http.StatusBadRequest, "a JSON body with content or attachments is required")
		return
	}
	if s.Hooks.BeforeMessage != nil {
		ch, err := s.Hooks.BeforeMessage(r.Context(), sess, req.Content)
		if err := beforeChange(sess, sess.Actor, ch, err); err != nil {
			writeHookErr(w, err)
			return
		}
	}
	parts := events.TextContent(req.Content)
	arc, stored, err := postMessage(r.Context(), s.Persistor, s.Enqueuer, s.Media, sess, parts, req.Attachments, s.maxAttachmentBytes(), s.logger())
	if errors.Is(err, ErrBadAttachment) {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}

	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		s.streamArc(w, r, sess.ID, stored[0].Seq, arc)
		return
	}
	writeJSON(w, http.StatusAccepted, apiproto.SendMessageResponse{
		MessageID: stored[0].ID, ArcID: arc, TriggerSeq: stored[0].Seq,
	})
}

// getMedia serves one media item of a session: the bytes out of the
// session-scoped store minted from the provider with the bare session ID.
// It is authorized like every other session route, but under its own op, so
// a policy can treat media reads separately; a key from another session is a
// 404, because the scoped store does not have it.
func (s *Server) getMedia(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionMedia, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	if s.Media == nil {
		writeErr(w, http.StatusInternalServerError, "the server has no media store provider")
		return
	}
	sessionMedia, err := s.Media.Store(sess.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	data, mime, err := sessionMedia.Get(r.Context(), r.PathValue("key"))
	if err != nil {
		writeErr(w, http.StatusNotFound, "no media under that key")
		return
	}
	w.Header().Set("Content-Type", mime)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// listMessages returns the session's user and assistant messages in log order.
func (s *Server) listMessages(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	_, evs, err := s.Source.GetEventsForSession(r.Context(), sid, common.ReadOptions{After: -1})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	byArc := map[string]*history.Arc{}
	for _, a := range h.Arcs {
		byArc[a.ID] = a
	}
	out := []apiproto.MessageDTO{}
	for _, ev := range evs {
		var role history.MessageRole
		var content string
		var attachments []events.MediaRef
		switch pl := ev.Payload.(type) {
		case events.UserMessagePayload:
			role, content = history.MessageRoleUser, events.PartsText(pl.Content)
			for _, part := range pl.Content {
				if part.Media != nil {
					attachments = append(attachments, *part.Media)
				}
			}
		case events.AssistantMessagePayload:
			role, content = history.MessageRoleAssistant, pl.Content
		default:
			continue
		}
		arcID := ""
		if ev.CorrelationID != nil {
			arcID = *ev.CorrelationID
		}
		dto := apiproto.MessageDTO{ID: ev.ID, ArcID: arcID, Seq: ev.Seq, Role: role, Content: content, Actor: ev.Actor, Attachments: attachments}
		if a := byArc[arcID]; a != nil && a.OpenedByTask != "" {
			dto.OpenedByTask = a.OpenedByTask
			dto.TaskArcKind = a.TaskArcKind
		}
		out = append(out, dto)
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": out})
}

// transcript returns the model-facing projection with the session's modes:
// per arc when ?arc= is given, every arc of the session in log order
// otherwise.
func (s *Server) transcript(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sess.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	modes := sess.ProjectionModes()
	if arc := r.URL.Query().Get("arc"); arc != "" {
		tr, err := h.Project(arc, modes)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, tr)
		return
	}
	all := map[string]any{"arcs": []any{}}
	for _, a := range h.Arcs {
		tr, err := h.Project(a.ID, modes)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		all["arcs"] = append(all["arcs"].([]any), tr)
	}
	writeJSON(w, http.StatusOK, all)
}

// getFold returns the session's whole fold: arcs, tasks, interrupts, in one
// read of the log.
func (s *Server) getFold(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, h)
}

// listEvents pages the session's raw log.
func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	// Seqs start at 0, so an absent after means -1 (the whole log); an
	// explicit after=0 means above the first event.
	after := -1
	if q := r.URL.Query().Get("after"); q != "" {
		after, _ = strconv.Atoi(q)
	}
	limit := 200
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	// One paged read above the caller's high-water mark, served by the
	// store's index — not a scan of the whole session.
	_, evs, err := s.Source.GetEventsForSession(r.Context(), sid, common.ReadOptions{After: after, Limit: limit})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := []*events.Event{}
	next := after
	for _, ev := range evs {
		out = append(out, ev)
		next = ev.Seq
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": out, "next_seq": next})
}

// cancelArc records a cancel for the named arc — or the session's latest open
// arc — and wakes any run holding it.
func (s *Server) cancelArc(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	actor, ok := s.actor(w, r)
	if !ok {
		return
	}
	if err := s.authorize(r.Context(), actor, catalog.OpSessionCancel, sess); err != nil {
		writeHookErr(w, err)
		return
	}
	var req apiproto.CancelRequest
	_ = decodeJSON(r, &req)
	arc, seq, err := cancelArc(r.Context(), s.Persistor, s.Enqueuer, s.Cancels, s.Source, sess, req.Arc, req.Reason)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"arc": arc, "seq": seq})
}

// --- interrupts ---

func (s *Server) listInterrupts(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := []apiproto.InterruptDTO{}
	for _, arc := range h.Arcs {
		for _, in := range arc.Interrupts {
			if in.ResolvedSeq != nil {
				continue
			}
			out = append(out, apiproto.InterruptDTO{
				ID: in.ID, ArcID: in.CorrelationID, CausationID: in.CausationID, Reason: in.Reason,
			})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"interrupts": out})
}

func (s *Server) answerInterrupt(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	iid := r.PathValue("iid")
	var req apiproto.AnswerInterruptRequest
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "a JSON body with a response is required")
		return
	}
	seq, err := answerInterrupt(r.Context(), s.Persistor, s.Enqueuer, s.Source, sess, iid, req.Response, req.IsRejected)
	if errors.Is(err, ErrInterruptNotFound) {
		writeErr(w, http.StatusNotFound, "no pending interrupt "+iid)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"interrupt": iid, "seq": seq})
}

// --- tasks ---

func taskDTO(t *history.AsyncTask) apiproto.TaskDTO {
	dto := apiproto.TaskDTO{
		ID: t.ID, Name: t.TaskName, Status: t.Status,
		ExternalRef: t.ExternalRef, Settled: t.Status == events.TaskStatusSuccess || t.Status == events.TaskStatusFailed || t.Status == events.TaskStatusCancelled,
	}
	if t.Actor != nil {
		dto.Actor = *t.Actor
	}
	return dto
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]apiproto.TaskDTO, 0, len(h.Tasks))
	for _, t := range h.TasksInOrder() {
		out = append(out, taskDTO(t))
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": out})
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := fold(r.Context(), s.Source, sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	t := h.Tasks[r.PathValue("tid")]
	if t == nil {
		writeErr(w, http.StatusNotFound, "no such task")
		return
	}
	writeJSON(w, http.StatusOK, taskDTO(t))
}

// cancelTask records a task-addressed cancel. The run's guarded writes refuse
// once the log shows it; the task's controller is reached through the run.
// a2aNotify serves A2A push notifications at the api's public URL (callback
// mode "api"): the notification's task ID is resolved against every
// session's log by external ref, and the mapped event is appended there.
func (s *Server) a2aNotify(w http.ResponseWriter, r *http.Request) {
	sessions, err := s.Sessions.ListSessions(r.Context(), "")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	resolve := func(externalRef string) (ingress.TaskResolution, error) {
		for _, sess := range sessions {
			_, all, err := s.Source.GetEventsForSession(r.Context(), sess.ID, common.ReadOptions{After: -1})
			if err != nil {
				continue
			}
			h, err := history.Replay(all)
			if err != nil {
				continue
			}
			var records []ingress.TaskRecord
			for _, t := range h.TasksInOrder() {
				records = append(records, ingress.TaskRecord{
					InvokeID:    t.ID,
					ExternalRef: t.ExternalRef,
					Settled:     t.Status == events.TaskStatusSuccess || t.Status == events.TaskStatusFailed || t.Status == events.TaskStatusCancelled,
				})
			}
			if res, err := ingress.ResolveTaskInSession(records, externalRef); err == nil {
				return res, nil
			}
		}
		return ingress.TaskResolution{}, ingress.ErrNoSuchTask
	}
	webhook := &ingress.A2AWebhook{
		Resolve: resolve,
		Append: func(ev *events.Event) error {
			ev.ID = common.NewEventID()
			ev.Timestamp = time.Now()
			_, err := s.Persistor.Persist(r.Context(), ev)
			return err
		},
	}
	webhook.Handler().ServeHTTP(w, r)
}

func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	tid := r.PathValue("tid")
	var req apiproto.CancelRequest
	_ = decodeJSON(r, &req)
	seq, err := cancelTask(r.Context(), s.Persistor, sess, tid, req.Reason)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"task": tid, "seq": seq})
}

// provideTaskInput answers a waiting task: the request_id must be the pending
// INPUT_REQUESTED event's ID, and the answer is recorded as INPUT_PROVIDED and
// the arc that asked is enqueued so the run forwards it to the task's runner.
func (s *Server) provideTaskInput(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	tid := r.PathValue("tid")
	var req apiproto.ProvideTaskInputRequest
	if err := decodeJSON(r, &req); err != nil || req.Input == "" {
		writeErr(w, http.StatusBadRequest, "a JSON body with request_id and input is required")
		return
	}
	seq, err := provideTaskInput(r.Context(), s.Persistor, s.Enqueuer, s.Source, sess, tid, req.RequestID, req.Input)
	switch {
	case errors.Is(err, ErrTaskNotFound):
		writeErr(w, http.StatusNotFound, "no such task")
	case errors.Is(err, ErrTaskNotWaiting), errors.Is(err, ErrRequestIDMismatch):
		writeErr(w, http.StatusConflict, err.Error())
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err.Error())
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{"task": tid, "seq": seq})
	}
}
