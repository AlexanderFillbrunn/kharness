package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	apiproto "fillbrunn.ai/kube-agent/proto/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// fold loads a session's log into a History.
func (s *Server) fold(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := s.Source.GetEventsForSession(ctx, sessionID, common.ReadOptions{})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

func (s *Server) sessionOr404(w http.ResponseWriter, r *http.Request, sid string) *Session {
	sess, err := s.Catalog.GetSession(r.Context(), sid)
	if errors.Is(err, ErrNotFound) {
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

func agentDTO(a AgentDef) apiproto.AgentDTO {
	return apiproto.AgentDTO{
		Name: a.Name, Description: a.Description, SystemPrompt: a.SystemPrompt,
		Config: a.Config, CreatedAt: a.CreatedAt, UpdatedAt: a.UpdatedAt,
	}
}

func (s *Server) createAgent(w http.ResponseWriter, r *http.Request) {
	var req apiproto.AgentRequest
	if err := decodeJSON(r, &req); err != nil || req.Name == "" {
		writeErr(w, http.StatusBadRequest, "a JSON body with a name is required")
		return
	}
	def := AgentDef{Name: req.Name, Description: req.Description, SystemPrompt: req.SystemPrompt, Config: req.Config}
	if err := s.Catalog.CreateAgent(r.Context(), def); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	created, _ := s.Catalog.GetAgent(r.Context(), req.Name)
	writeJSON(w, http.StatusCreated, agentDTO(*created))
}

func (s *Server) listAgents(w http.ResponseWriter, r *http.Request) {
	agents, err := s.Catalog.ListAgents(r.Context())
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
	a, err := s.Catalog.GetAgent(r.Context(), r.PathValue("agent"))
	if errors.Is(err, ErrNotFound) {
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
	def := AgentDef{Name: req.Name, Description: req.Description, SystemPrompt: req.SystemPrompt, Config: req.Config}
	if err := s.Catalog.UpdateAgent(r.Context(), def); err != nil {
		if errors.Is(err, ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such agent")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	updated, _ := s.Catalog.GetAgent(r.Context(), req.Name)
	writeJSON(w, http.StatusOK, agentDTO(*updated))
}

func (s *Server) deleteAgent(w http.ResponseWriter, r *http.Request) {
	if err := s.Catalog.DeleteAgent(r.Context(), r.PathValue("agent")); err != nil {
		if errors.Is(err, ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such agent")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": r.PathValue("agent")})
}

// agentSurface returns the agent's declared tool/task surface. Resolving MCP
// servers and A2A cards into live tools happens in the worker; the API returns
// the declared config.
func (s *Server) agentSurface(w http.ResponseWriter, r *http.Request) {
	a, err := s.Catalog.GetAgent(r.Context(), r.PathValue("agent"))
	if errors.Is(err, ErrNotFound) {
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
	if _, err := s.Catalog.GetAgent(r.Context(), req.Agent); err != nil {
		writeErr(w, http.StatusBadRequest, "no such agent "+req.Agent)
		return
	}
	sess := Session{ID: common.NewEventID(), Agent: req.Agent, Actor: req.Actor}
	if err := s.Catalog.CreateSession(r.Context(), sess); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, apiproto.SessionDTO{ID: sess.ID, Agent: sess.Agent, Actor: sess.Actor, OpenedAt: sess.OpenedAt})
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request) {
	sessions, err := s.Catalog.ListSessions(r.Context(), r.URL.Query().Get("agent"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := make([]apiproto.SessionDTO, 0, len(sessions))
	for _, sess := range sessions {
		out = append(out, apiproto.SessionDTO{ID: sess.ID, Agent: sess.Agent, Actor: sess.Actor, OpenedAt: sess.OpenedAt})
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": out})
}

func (s *Server) getSession(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	writeJSON(w, http.StatusOK, apiproto.SessionDTO{ID: sess.ID, Agent: sess.Agent, Actor: sess.Actor, OpenedAt: sess.OpenedAt})
}

func (s *Server) deleteSession(w http.ResponseWriter, r *http.Request) {
	if err := s.Catalog.DeleteSession(r.Context(), r.PathValue("sid")); err != nil {
		if errors.Is(err, ErrNotFound) {
			writeErr(w, http.StatusNotFound, "no such session")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": r.PathValue("sid")})
}

// --- messages ---

// postMessage opens an arc with the message and enqueues it for a worker. The
// opening USER_MESSAGE is written before the enqueue, so the log names the arc
// before anything works it. With Accept: text/event-stream the response is the
// arc's stream instead of a JSON ack.
func (s *Server) postMessage(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	var req apiproto.SendMessageRequest
	if err := decodeJSON(r, &req); err != nil || strings.TrimSpace(req.Content) == "" {
		writeErr(w, http.StatusBadRequest, "a JSON body with content is required")
		return
	}
	arc := req.Arc
	if arc == "" {
		arc = common.NewEventID()
	}
	opening := &events.Event{
		SessionID:     sess.ID,
		AgentID:       sess.Agent,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arc,
		Actor:         sess.Actor,
		Payload:       events.UserMessagePayload{Content: req.Content, Actor: sess.Actor},
	}
	stored, err := s.Persistor.Persist(r.Context(), opening)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	ref := common.ArcRef{SessionID: sess.ID, ArcID: arc}
	if s.Enqueuer != nil {
		if err := s.Enqueuer.Enqueue(r.Context(), ref, sess.Agent, stored[0].Seq); err != nil {
			s.logger().WarnContext(r.Context(), "enqueue failed, the message is logged", "arc", arc, "error", err)
		}
	}

	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		s.streamArc(w, r, sess.ID, stored[0].Seq, arc)
		return
	}
	writeJSON(w, http.StatusAccepted, apiproto.SendMessageResponse{
		MessageID: stored[0].ID, ArcID: arc, TriggerSeq: stored[0].Seq,
	})
}

// listMessages returns the session's user and assistant messages in log order.
func (s *Server) listMessages(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := s.fold(r.Context(), sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	_, evs, err := s.Source.GetEventsForSession(r.Context(), sid, common.ReadOptions{})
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
		var role, content string
		switch pl := ev.Payload.(type) {
		case events.UserMessagePayload:
			role, content = "user", pl.Content
		case events.AssistantMessagePayload:
			role, content = "assistant", pl.Content
		default:
			continue
		}
		arcID := ""
		if ev.CorrelationID != nil {
			arcID = *ev.CorrelationID
		}
		dto := apiproto.MessageDTO{ID: ev.ID, ArcID: arcID, Seq: ev.Seq, Role: role, Content: content, Actor: ev.Actor}
		if a := byArc[arcID]; a != nil && a.OpenedByTask != "" {
			dto.OpenedByTask = a.OpenedByTask
		}
		out = append(out, dto)
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": out})
}

// transcript returns the model-facing projection: per arc when ?arc= is given,
// every arc of the session in log order otherwise.
func (s *Server) transcript(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := s.fold(r.Context(), sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if arc := r.URL.Query().Get("arc"); arc != "" {
		tr, err := h.Project(arc, history.DefaultModes())
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, tr)
		return
	}
	all := map[string]any{"arcs": []any{}}
	for _, a := range h.Arcs {
		tr, err := h.Project(a.ID, history.DefaultModes())
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		all["arcs"] = append(all["arcs"].([]any), tr)
	}
	writeJSON(w, http.StatusOK, all)
}

// listEvents pages the session's raw log.
func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	after, _ := strconv.Atoi(r.URL.Query().Get("after"))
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
	var req apiproto.CancelRequest
	_ = decodeJSON(r, &req)
	arc := req.Arc
	if arc == "" {
		h, err := s.fold(r.Context(), sess.ID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		if len(h.Arcs) == 0 {
			writeErr(w, http.StatusBadRequest, "the session has no arc to cancel")
			return
		}
		arc = h.Arcs[len(h.Arcs)-1].ID
	}
	var reason *string
	if req.Reason != "" {
		reason = &req.Reason
	}
	stored, err := s.Persistor.Persist(r.Context(), &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.CancelEventType,
		CorrelationID: &arc, Actor: sess.Actor,
		Payload: events.CancelPayload{Reason: reason},
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	ref := common.ArcRef{SessionID: sess.ID, ArcID: arc}
	if s.Cancels != nil {
		_ = s.Cancels.NotifyCancel(r.Context(), ref)
	}
	if s.Enqueuer != nil {
		_ = s.Enqueuer.Enqueue(r.Context(), ref, sess.Agent, stored[0].Seq)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"arc": arc, "seq": stored[0].Seq})
}

// --- interrupts ---

func (s *Server) listInterrupts(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if s.sessionOr404(w, r, sid) == nil {
		return
	}
	h, err := s.fold(r.Context(), sid)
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
	iid := r.PathValue("iid")
	var req apiproto.AnswerInterruptRequest
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "a JSON body with a response is required")
		return
	}
	// Find the interrupt's session and arc from the log: interrupts live in
	// sessions, so scan open sessions' folds. Sessions are few per process
	// config; the catalog lists them.
	sessions, err := s.Catalog.ListSessions(r.Context(), "")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, sess := range sessions {
		h, err := s.fold(r.Context(), sess.ID)
		if err != nil {
			continue
		}
		for _, arc := range h.Arcs {
			for _, in := range arc.Interrupts {
				if in.ID != iid || in.ResolvedSeq != nil {
					continue
				}
				stored, err := s.Persistor.Persist(r.Context(), &events.Event{
					SessionID: sess.ID, AgentID: sess.Agent, Typ: events.InterruptResponseEventType,
					CorrelationID: &arc.ID, Actor: sess.Actor,
					Payload: events.InterruptResponsePayload{
						CausationID: in.CausationID, Response: req.Response, IsRejected: req.IsRejected, Actor: sess.Actor,
					},
				})
				if err != nil {
					writeErr(w, http.StatusInternalServerError, err.Error())
					return
				}
				ref := common.ArcRef{SessionID: sess.ID, ArcID: arc.ID}
				if s.Enqueuer != nil {
					_ = s.Enqueuer.Enqueue(r.Context(), ref, sess.Agent, stored[0].Seq)
				}
				writeJSON(w, http.StatusAccepted, map[string]any{"interrupt": iid, "seq": stored[0].Seq})
				return
			}
		}
	}
	writeErr(w, http.StatusNotFound, "no pending interrupt "+iid)
}

// --- tasks ---

func taskDTO(t *history.AsyncTask) apiproto.TaskDTO {
	dto := apiproto.TaskDTO{
		ID: t.ID, Name: t.TaskName, Status: string(t.Status),
		ExternalRef: t.ExternalRef, Settled: t.Status == history.AsyncTaskSuccess || t.Status == history.AsyncTaskFailed || t.Status == history.AsyncTaskCancelled,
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
	h, err := s.fold(r.Context(), sid)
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
	h, err := s.fold(r.Context(), sid)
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
func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) {
	sess := s.sessionOr404(w, r, r.PathValue("sid"))
	if sess == nil {
		return
	}
	tid := r.PathValue("tid")
	var req apiproto.CancelRequest
	_ = decodeJSON(r, &req)
	var reason *string
	if req.Reason != "" {
		reason = &req.Reason
	}
	stored, err := s.Persistor.Persist(r.Context(), &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.CancelEventType,
		CorrelationID: &tid, Actor: sess.Actor,
		Payload: events.CancelPayload{Reason: reason, TaskID: &tid},
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"task": tid, "seq": stored[0].Seq})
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
	h, err := s.fold(r.Context(), sess.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	task := h.Tasks[tid]
	if task == nil {
		writeErr(w, http.StatusNotFound, "no such task")
		return
	}
	if task.Status != history.AsyncTaskWaiting {
		writeErr(w, http.StatusConflict, "task "+tid+" is not waiting for input, it reads as "+string(task.Status))
		return
	}
	var pending *history.AsyncTaskEvent
	for i := range task.Events {
		if task.Events[i].Type == history.AsyncTaskEventInputRequested {
			pending = &task.Events[i]
		}
	}
	if pending == nil || pending.ID != req.RequestID {
		writeErr(w, http.StatusConflict, "request_id does not match the task's pending question")
		return
	}
	// The record lands on the arc the ask opened, which is where the answer
	// belongs: that arc exists, so the event attaches to it and opens no other.
	answerArc := task.CorrelationID
	if task.WaitingArc != nil {
		answerArc = *task.WaitingArc
	}
	stored, err := s.Persistor.Persist(r.Context(), &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.AsyncTaskInputProvidedEventType,
		CorrelationID: &answerArc, Actor: sess.Actor,
		Payload: events.AsyncTaskInputProvidedPayload{CausationID: tid, Message: req.Input},
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if s.Enqueuer != nil {
		_ = s.Enqueuer.Enqueue(r.Context(), common.ArcRef{SessionID: sess.ID, ArcID: answerArc}, sess.Agent, stored[0].Seq)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"task": tid, "seq": stored[0].Seq})
}
