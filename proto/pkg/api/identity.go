package api

import (
	"errors"
	"fmt"
	"net/http"

	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// IdentityExtractor turns an inbound HTTP request into the actor the request
// acts as. The actor is written into sessions and events, so an extractor
// must never return an empty user: it returns an error instead, and the
// server answers 401. Richer claims (roles, scopes) stay in the request
// context for hooks to read — only {UserID, TenantID} is the identity.
type IdentityExtractor interface {
	Extract(r *http.Request) (users.Actor, error)
}

// Default identity headers, set by oauth2-proxy in front of the API.
const (
	DefaultUserHeader   = "X-Forwarded-User"
	DefaultTenantHeader = "X-Forwarded-Tenant"
)

// HeaderIdentity extracts the actor from two request headers, the ones an
// oauth2-proxy in front of the API sets. Empty header fields use the
// defaults. A missing user header is an error naming the headers expected.
type HeaderIdentity struct {
	UserHeader   string
	TenantHeader string
}

func (h HeaderIdentity) userHeader() string {
	if h.UserHeader != "" {
		return h.UserHeader
	}
	return DefaultUserHeader
}

func (h HeaderIdentity) tenantHeader() string {
	if h.TenantHeader != "" {
		return h.TenantHeader
	}
	return DefaultTenantHeader
}

// Extract reads the headers into an Actor. Tenant may be empty — single-tenant
// deployments leave the tenant header unset.
func (h HeaderIdentity) Extract(r *http.Request) (users.Actor, error) {
	user := r.Header.Get(h.userHeader())
	if user == "" {
		return users.Actor{}, fmt.Errorf("no identity: set the %q (and optionally %q) header", h.userHeader(), h.tenantHeader())
	}
	return users.Actor{UserID: user, TenantID: r.Header.Get(h.tenantHeader())}, nil
}

// ErrNoIdentity is returned by extractors that find no identity on a request;
// the server maps it to 401.
var ErrNoIdentity = errors.New("no identity on the request")
