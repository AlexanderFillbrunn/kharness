package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// cookieIdentity is a custom extractor: the actor comes from a session cookie,
// not headers.
type cookieIdentity struct{}

func (cookieIdentity) Extract(r *http.Request) (users.Actor, error) {
	c, err := r.Cookie("session")
	if err != nil {
		return users.Actor{}, apiproto.ErrNoIdentity
	}
	return users.Actor{UserID: c.Value, TenantID: "cookies"}, nil
}

func TestCreateSessionWithoutIdentityHeaderIs401(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	req := httptest.NewRequest("POST", "/api/v1/sessions", strings.NewReader(`{"agent":"helper"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d, want 401", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "X-Forwarded-User") {
		t.Errorf("401 body %q does not name the expected header", rec.Body.String())
	}
}

func TestCreateSessionTakesActorFromHeaders(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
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
	if sess.Actor != (users.Actor{UserID: "alice", TenantID: "acme"}) {
		t.Errorf("session actor = %+v, want alice/acme from headers", sess.Actor)
	}
}

func TestCustomIdentityExtractor(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	srv.Identity = cookieIdentity{}
	doCookie := func(method, path string, body any) *httptest.ResponseRecorder {
		var rdr io.Reader
		if body != nil {
			raw, _ := json.Marshal(body)
			rdr = strings.NewReader(string(raw))
		}
		req := httptest.NewRequest(method, path, rdr)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.AddCookie(&http.Cookie{Name: "session", Value: "carol"})
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}
	if rec := doCookie("POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"}); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	// No identity headers set by do(): the cookie extractor must not see them.
	rec := doCookie("POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create session with cookie identity: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.Actor != (users.Actor{UserID: "carol", TenantID: "cookies"}) {
		t.Errorf("session actor = %+v, want carol/cookies from the cookie", sess.Actor)
	}
}
