package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// a2aNotify is the inbound side of A2A push notifications in a multi-service
// deployment: remote agents POST task updates here (registered via
// tasks/pushNotificationConfig/set with this URL), and they are reported
// into the shared log and the arc they settle is enqueued, exactly as if the
// runner had reported in-process. The CLI's a2a_callback mode "api" points
// remote agents at this endpoint.
func (s *Server) a2aNotify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	note, err := ingress.DecodeNotification(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reports, err := ingress.NewTaskReports(common.MintIdentity(s.Persistor), s.Source, ingress.RemoteKinds{}, s.Enqueuer)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	// A notification names only the task; the session holding it is found by
	// scanning the sessions' logs, and the session's agent is whose name the
	// report is worked under.
	resolve := func(ctx context.Context, id string) (common.TaskRef, error) {
		sessions, err := s.Sessions.ListSessions(ctx, "")
		if err != nil {
			return common.TaskRef{}, err
		}
		for _, sess := range sessions {
			if ref, err := ingress.ResolveTaskInSession(ctx, s.Source, sess.ID, id); err == nil {
				return ref, nil
			}
		}
		return common.TaskRef{}, fmt.Errorf("%w: no session holds a task named %s", ingress.ErrNoSuchTask, id)
	}
	agentID := "a2a"
	if ref, rerr := resolve(r.Context(), note.TaskID); rerr == nil {
		if sess, serr := s.Sessions.GetSession(r.Context(), ref.SessionID); serr == nil && sess != nil && sess.Agent != "" {
			agentID = sess.Agent
		}
	}
	if err := reports.ReportNotification(r.Context(), resolve, agentID, note); err != nil {
		status := http.StatusConflict
		if errors.Is(err, ingress.ErrNoSuchTask) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	w.WriteHeader(http.StatusOK)
}
