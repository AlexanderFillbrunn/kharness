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
// The actor arrives as the struct, not a flattened string: how tenant, user
// and impersonation map to a credential is the store's policy, not the
// caller's. The env implementation reads <TENANT>_<USER>_<KEY> first, then
// <USER>_<KEY>, then the shared <KEY>; a vault implementation looks up by
// actor and key.
type SecretStore interface {
	Get(ctx context.Context, actor users.Actor, key string) (string, error)
}

// EnvSecretStore resolves secrets from environment variables.
type EnvSecretStore struct{}

// Get returns the most specific per-actor variable where set, else the
// shared one: <TENANT>_<USER>_<KEY> wins over <USER>_<KEY> wins over <KEY>.
func (EnvSecretStore) Get(_ context.Context, actor users.Actor, key string) (string, error) {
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
