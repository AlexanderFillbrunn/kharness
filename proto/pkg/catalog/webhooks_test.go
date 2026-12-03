package catalog_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
	"fillbrunn.ai/kube-agent/proto/pkg/webhooks"
)

func TestNewWebhooksValidatesEventNames(t *testing.T) {
	if _, err := catalog.NewWebhooks(map[webhooks.Event]string{}, nil, true); err == nil {
		t.Error("empty map: want an error")
	}
	if _, err := catalog.NewWebhooks(map[webhooks.Event]string{"session.create.befor": "https://x.example.com/"}, nil, false); err == nil {
		t.Error("typo'd event: want an unknown-event error")
	}
}

func TestWebhookAuthorizeDecidesSync(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Webhook-Event") != "authorize" {
			t.Errorf("event header = %q", r.Header.Get("X-Webhook-Event"))
		}
		var req catalog.AuthorizeRequest
		_ = json.NewDecoder(r.Body).Decode(&struct {
			Data *catalog.AuthorizeRequest `json:"data"`
		}{Data: &req})
		w.WriteHeader(200)
		_ = json.NewEncoder(w).Encode(catalog.AuthorizeDecision{Allow: false, Reason: "not your session"})
	}))
	defer srv.Close()

	h, err := catalog.NewWebhooks(map[webhooks.Event]string{catalog.EventAuthorize: srv.URL}, srv.Client(), true)
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	defer func() { _ = h.Close(context.Background()) }()

	d, err := h.Hooks().Authorize(context.Background(), catalog.AuthorizeRequest{
		Actor: users.Actor{UserID: "mallory"}, Op: catalog.OpSessionRead, Target: &catalog.Session{ID: "s1"},
	})
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if d.Allow || d.Reason != "not your session" {
		t.Errorf("decision = %+v, want the webhook's deny", d)
	}
}

func TestWebhookBeforeSessionCreateSyncAndLocalWins(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("X-Webhook-Event"))
		w.WriteHeader(200)
		_ = json.NewEncoder(w).Encode(catalog.Change{Data: map[string]any{"plan": "pro"}})
	}))
	defer srv.Close()

	h, err := catalog.NewWebhooks(map[webhooks.Event]string{
		catalog.EventSessionCreateBefore: srv.URL,
		catalog.EventSessionCreateAfter:  srv.URL,
	}, srv.Client(), true)
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	defer func() { _ = h.Close(context.Background()) }()

	// No local hook: the sync webhook decides and its Data lands in the change.
	ch, err := h.Hooks().BeforeSessionCreate(context.Background(), &catalog.Session{ID: "s1"})
	if err != nil {
		t.Fatalf("BeforeSessionCreate: %v", err)
	}
	if ch.Data["plan"] != "pro" {
		t.Errorf("change = %+v, want the webhook's Data", ch)
	}

	// Local hook set: it wins, the webhook is only notified (async after hook).
	local := catalog.Hooks{
		BeforeSessionCreate: func(_ context.Context, _ *catalog.Session) (catalog.Change, error) {
			return catalog.Change{Data: map[string]any{"plan": "local"}}, nil
		},
		AfterSessionCreate: func(_ context.Context, _ *catalog.Session) {},
	}
	merged := h.Compose(local)
	ch, err = merged.BeforeSessionCreate(context.Background(), &catalog.Session{ID: "s1"})
	if err != nil {
		t.Fatalf("BeforeSessionCreate: %v", err)
	}
	if ch.Data["plan"] != "local" {
		t.Errorf("local hook lost: change = %+v", ch)
	}
	merged.AfterSessionCreate(context.Background(), &catalog.Session{ID: "s1"})
	deadline := time.Now().Add(2 * time.Second)
	for len(got) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !contains(got, "session.create.before") || !contains(got, "session.create.after") {
		t.Errorf("webhook notifications = %v, want before+after delivered", got)
	}
}

func TestWebhookSyncFailureFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
	}))
	defer srv.Close()
	h, err := catalog.NewWebhooks(map[webhooks.Event]string{catalog.EventSessionCreateBefore: srv.URL}, srv.Client(), true)
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	defer func() { _ = h.Close(context.Background()) }()
	_, err = h.Hooks().BeforeSessionCreate(context.Background(), &catalog.Session{ID: "s1"})
	if err == nil || !strings.Contains(err.Error(), "webhook failed") {
		t.Errorf("err = %v, want a fail-closed webhook error", err)
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}
