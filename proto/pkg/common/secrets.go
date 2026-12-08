package common

import (
	"context"
	"fmt"
	"os"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// SecretStore is the one credential contract for model sources and MCP/A2A
// configs. Secrets are referenced by key and resolved per actor at resolve
// time; they never appear in definitions, configs, the database, or the log.
//
// The actor is read from the context (users.ActorFrom), so the caller that
// establishes the actor on the context — a worker deriving it from the arc in
// the log — is the one whose credential resolves. A context without an actor
// resolves as the empty actor, which a store reads as the shared credential.
// How tenant, user and impersonation map to a credential is the store's
// policy, not the caller's. The env implementation reads <TENANT>_<USER>_<KEY>
// first, then <USER>_<KEY>, then the shared <KEY>; a vault implementation
// looks up by actor and key.
//
// Implementations must be safe for concurrent use: parallel tool calls
// resolve their credentials at once.
type SecretStore interface {
	Get(ctx context.Context, key string) (string, error)
}

// EnvSecretStore resolves secrets from environment variables.
type EnvSecretStore struct{}

// Get returns the most specific per-actor variable where set, else the
// shared one: <TENANT>_<USER>_<KEY> wins over <USER>_<KEY> wins over <KEY>.
// The actor is the one on the context.
func (EnvSecretStore) Get(ctx context.Context, key string) (string, error) {
	actor := users.ActorFrom(ctx)
	if actor.TenantID != "" {
		if v := os.Getenv(envName(actor.TenantID, actor.UserID, key)); v != "" {
			return v, nil
		}
	}
	if v := os.Getenv(envName("", actor.UserID, key)); v != "" {
		return v, nil
	}
	if v := os.Getenv(envName("", "", key)); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("common: no secret %q for actor %s/%s", key, actor.TenantID, actor.UserID)
}

// envName builds the variable name for a tenant, user and key, each
// uppercased with '-', '.', ' ' and '/' mapped to '_'.
func envName(tenant, user, key string) string {
	up := func(s string) string {
		out := []rune(s)
		for i, r := range out {
			if r == '-' || r == '.' || r == ' ' || r == '/' {
				out[i] = '_'
			}
		}
		return strings.ToUpper(string(out))
	}
	name := up(key)
	if user != "" {
		name = up(user) + "_" + name
	}
	if tenant != "" {
		name = up(tenant) + "_" + name
	}
	return name
}
