package common

import (
	"context"
	"fmt"
	"os"
	"strings"
)

// SecretStore is the one credential contract for model sources and MCP/A2A
// configs. Secrets are referenced by key and resolved per actor at resolve
// time; they never appear in definitions, configs, the database, or the log.
//
// The env implementation reads <ACTOR>_<KEY> first, then <KEY>; a vault
// implementation looks up by actor and key.
type SecretStore interface {
	Get(ctx context.Context, actor, key string) (string, error)
}

// EnvSecretStore resolves secrets from environment variables:
// ACTOR_KEY (actor uppercased, key uppercased) wins over the shared KEY.
type EnvSecretStore struct{}

// Get returns the per-actor variable where set, else the shared one.
func (EnvSecretStore) Get(_ context.Context, actor, key string) (string, error) {
	up := func(s string) string {
		out := []rune(s)
		for i, r := range out {
			if r == '-' || r == '.' || r == ' ' {
				out[i] = '_'
			}
		}
		return strings.ToUpper(string(out))
	}
	if actor != "" {
		if v := os.Getenv(up(actor) + "_" + up(key)); v != "" {
			return v, nil
		}
	}
	if v := os.Getenv(up(key)); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("common: no secret %q for actor %q", key, actor)
}
