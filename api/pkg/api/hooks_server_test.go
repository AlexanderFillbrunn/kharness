package api

import (
	"context"
	"encoding/json"
	"errors"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func hooksServer(t *testing.T, hooks catalog.Hooks) (*Server, *inmeminfra.MemStore) {
	t.Helper()
	srv, store, _, _, _ := newTestServer(t)
	srv.Hooks = hooks
	return srv, store
}

func TestDenySessionCreateWritesNothing(t *testing.T) {
	srv, store := hooksServer(t, catalog.Hooks{
		Authorize: func(_ context.Context, req catalog.AuthorizeRequest) (catalog.AuthorizeDecision, error) {
			if req.Op == catalog.OpSessionCreate {
				return catalog.AuthorizeDecision{Allow: false, Reason: "no sessions today"}, nil
			}
			return catalog.AuthorizeDecision{Allow: true}, nil
		},
	})
	if rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"}); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	rec := do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("code = %d, want 403", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "no sessions today") {
		t.Errorf("body %q does not carry the reason", rec.Body.String())
	}
	sessions, err := srv.Sessions.ListSessions(context.Background(), "")
	if err != nil || len(sessions) != 0 {
		t.Errorf("sessions = %v, %v; want none — the denial wrote no row", sessions, err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), "", common.ReadOptions{After: -1})
	if len(evs) != 0 {
		t.Errorf("events = %d, want none — the denial wrote no event", len(evs))
	}
}

func TestBeforeSessionCreateDataLandsInRow(t *testing.T) {
	srv, _ := hooksServer(t, catalog.Hooks{
		BeforeSessionCreate: func(_ context.Context, s *catalog.Session) (catalog.Change, error) {
			mutated := *s
			mutated.Data = map[string]any{"plan": "pro", "approved_by": "hooks"}
			return catalog.Change{Set: &mutated}, nil
		},
	})
	if rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"}); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	rec := do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.Data["plan"] != "pro" || sess.Data["approved_by"] != "hooks" {
		t.Errorf("session Data = %v, want the hook's Data merged in", sess.Data)
	}
	stored, err := srv.Sessions.GetSession(context.Background(), sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Data["plan"] != "pro" {
		t.Errorf("stored Data = %v, want the hook's Data persisted", stored.Data)
	}
}

func TestBeforeMessageBlockWritesNoEvent(t *testing.T) {
	srv, store := hooksServer(t, catalog.Hooks{
		BeforeMessage: func(_ context.Context, _ *catalog.Session, content string) (catalog.Change, error) {
			if strings.Contains(content, "secret") {
				return catalog.Change{Block: true, Reason: "message refused"}, nil
			}
			return catalog.Change{}, nil
		},
	})
	_, sid := createAgentAndSession(t, srv)
	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "the secret word"})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("code = %d, want 403", rec.Code)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 0 {
		t.Errorf("events = %d, want none — the blocked message wrote no event", len(evs))
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hello"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("allowed message: code = %d, want 202", rec.Code)
	}
}

func TestHookErrorFailsClosed(t *testing.T) {
	srv, _ := hooksServer(t, catalog.Hooks{
		Authorize: func(_ context.Context, _ catalog.AuthorizeRequest) (catalog.AuthorizeDecision, error) {
			return catalog.AuthorizeDecision{}, errors.New("policy service down")
		},
	})
	rec := do(t, srv, "GET", "/api/v1/agents", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("code = %d, want 500 — a hook error fails closed", rec.Code)
	}
}

func TestOwnerAuthorizeDeniesOtherUsersSession(t *testing.T) {
	srv, _ := hooksServer(t, catalog.Hooks{Authorize: catalog.OwnerAuthorize})
	if rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"}); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	rec := do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	_ = json.Unmarshal(rec.Body.Bytes(), &sess)
	if sess.Actor != (users.Actor{UserID: "alice", TenantID: "acme"}) {
		t.Fatalf("actor = %+v", sess.Actor)
	}
	// A different user reading alice's session is denied.
	req := do(t, srv, "GET", "/api/v1/sessions/"+sess.ID, nil)
	_ = req
	// do() always sends alice; craft mallory's request directly.
	mreq := newRequest(t, srv, "GET", "/api/v1/sessions/"+sess.ID, nil, "mallory", "acme")
	if mreq.Code != http.StatusForbidden {
		t.Errorf("mallory read: code = %d, want 403", mreq.Code)
	}
}

func TestUpdateSessionEndpoint(t *testing.T) {
	srv, _ := hooksServer(t, catalog.Hooks{
		BeforeSessionUpdate: func(_ context.Context, s *catalog.Session) (catalog.Change, error) {
			mutated := *s
			mutated.Data = map[string]any{"touched_by": "hook"}
			return catalog.Change{Set: &mutated}, nil
		},
	})
	_, sid := createAgentAndSession(t, srv)
	rec := do(t, srv, "PATCH", "/api/v1/sessions/"+sid, apiproto.UpdateSessionRequest{Data: map[string]any{"plan": "enterprise"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.Data["plan"] != "enterprise" || sess.Data["touched_by"] != "hook" {
		t.Errorf("Data = %v, want request data + hook data merged", sess.Data)
	}
}

// newRequest is do() with explicit identity headers.
func newRequest(t *testing.T, srv *Server, method, path string, body any, user, tenant string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(apiproto.DefaultUserHeader, user)
	req.Header.Set(apiproto.DefaultTenantHeader, tenant)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestBeforeHookSetReplacesRecordButKeepsActor(t *testing.T) {
	srv, _ := hooksServer(t, catalog.Hooks{
		BeforeSessionUpdate: func(_ context.Context, s *catalog.Session) (catalog.Change, error) {
			// A mutated record comes back in Set — including a forged actor,
			// which must not stick.
			return catalog.Change{Set: map[string]any{
				"id": s.ID, "agent": "helper", "modes": map[string]any{"foreign_arc": "note"},
				"actor": map[string]any{"user_id": "mallory", "tenant_id": "evil"},
			}}, nil
		},
	})
	_, sid := createAgentAndSession(t, srv)
	rec := do(t, srv, "PATCH", "/api/v1/sessions/"+sid, apiproto.UpdateSessionRequest{Data: map[string]any{"x": "1"}})
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.Actor != (users.Actor{UserID: "alice", TenantID: "acme"}) {
		t.Errorf("actor = %+v, want the original — hooks must not change it", sess.Actor)
	}
	if sess.Modes.ForeignArc != history.TreatmentNote {
		t.Errorf("modes = %+v, want the hook's mutated modes used", sess.Modes)
	}
}

// A policy that denies session.media gets a 403 on the media download, while
// posting the attachment itself (session.message) is allowed — the op is what
// separates the two.
func TestDenySessionMediaReadIs403(t *testing.T) {
	srv, store := hooksServer(t, catalog.Hooks{
		Authorize: func(_ context.Context, req catalog.AuthorizeRequest) (catalog.AuthorizeDecision, error) {
			if req.Op == catalog.OpSessionMedia {
				return catalog.AuthorizeDecision{Allow: false, Reason: "media is private"}, nil
			}
			return catalog.AuthorizeDecision{Allow: true}, nil
		},
	})
	_, sid := createAgentAndSession(t, srv)
	ref := postAttachment(t, srv, store, sid, "image/png", "png-bytes")

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/media/"+ref.Key, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("get media: %d, want 403", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "media is private") {
		t.Errorf("body %q does not carry the denial reason", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "png-bytes") {
		t.Errorf("the 403 body leaks the media bytes: %s", rec.Body.String())
	}
}
