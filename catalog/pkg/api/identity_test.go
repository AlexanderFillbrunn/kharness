package api_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
)

func TestHeaderIdentityDefaults(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Forwarded-User", "alice")
	r.Header.Set("X-Forwarded-Tenant", "acme")
	actor, err := apiproto.HeaderIdentity{}.Extract(r)
	if err != nil {
		t.Fatalf("Extract: %v", err)
	}
	if actor.UserID != "alice" || actor.TenantID != "acme" {
		t.Errorf("actor = %+v, want alice/acme", actor)
	}
}

func TestHeaderIdentityMissingUserIsAnErrorNamingHeaders(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	_, err := apiproto.HeaderIdentity{}.Extract(r)
	if err == nil {
		t.Fatal("missing user header was not an error")
	}
	if !strings.Contains(err.Error(), "X-Forwarded-User") || !strings.Contains(err.Error(), "X-Forwarded-Tenant") {
		t.Errorf("error %q does not name the expected headers", err)
	}
}

func TestHeaderIdentityCustomNamesAndEmptyTenant(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-User", "bob")
	h := apiproto.HeaderIdentity{UserHeader: "X-User", TenantHeader: "X-Tenant"}
	actor, err := h.Extract(r)
	if err != nil {
		t.Fatalf("Extract: %v", err)
	}
	if actor.UserID != "bob" || actor.TenantID != "" {
		t.Errorf("actor = %+v, want bob with empty tenant", actor)
	}
}
