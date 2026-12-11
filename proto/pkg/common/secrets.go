package common

import (
	"context"
	"fmt"
	"os"
	"strings"
	"unicode"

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

// envName builds the variable name for a tenant, user and key.
func envName(tenant, user, key string) string {
	name := EnvVarName(key)
	if user != "" {
		name = EnvVarName(user) + "_" + name
	}
	if tenant != "" {
		name = EnvVarName(tenant) + "_" + name
	}
	return name
}

// EnvVarName sanitizes s into an environment variable name: upper-cased, with
// every rune that is not a letter or digit mapped to '_'. It is the one
// sanitization rule for provider names and MCP auth keys alike.
func EnvVarName(s string) string {
	out := []rune(strings.ToUpper(s))
	for i, r := range out {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			out[i] = '_'
		}
	}
	return string(out)
}

// APIKeyEnvVar returns the environment variable holding the credential of the
// named catalog API key: <API-KEY>_API_KEY. The wire protocol is not part of
// the name, so every protocol of one provider (openai-responses and
// openai-chat, say) shares a single key.
func APIKeyEnvVar(apiKey string) string {
	return EnvVarName(apiKey) + "_API_KEY"
}

// ModelRefEnvStore resolves model credentials through a SecretStore: a
// "<api>/<model>" ref maps to the env var derived from its API key, so one
// credential serves every model and every wire protocol of that provider.
type ModelRefEnvStore struct {
	secrets SecretStore
}

// NewModelRefEnvStore returns a resolver that reads credentials from secrets.
func NewModelRefEnvStore(secrets SecretStore) ModelRefEnvStore {
	return ModelRefEnvStore{secrets: secrets}
}

// Credential resolves the credential for ref. The per-actor layering of the
// wrapped store applies to the derived variable as to any other key.
func (s ModelRefEnvStore) Credential(ctx context.Context, ref string) (string, error) {
	api, _, ok := strings.Cut(ref, "/")
	if !ok || api == "" {
		return "", fmt.Errorf("common: model ref %q is not <api>/<model>", ref)
	}
	if s.secrets == nil {
		return "", fmt.Errorf("common: model ref %q named but no secret store given", ref)
	}
	return s.secrets.Get(ctx, APIKeyEnvVar(api))
}
