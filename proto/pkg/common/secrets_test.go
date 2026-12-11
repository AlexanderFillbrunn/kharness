package common

import (
	"context"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func TestEnvSecretStoreResolvesByTenantThenUserThenShared(t *testing.T) {
	t.Setenv("ACME_ALICE_OPENAI_GPT_5", "tenant-cred")
	t.Setenv("ALICE_OPENAI_GPT_5", "user-cred")
	t.Setenv("OPENAI_GPT_5", "shared-cred")

	ctx := context.Background()
	store := EnvSecretStore{}
	aliceAcme := users.Actor{UserID: "alice", TenantID: "acme"}
	aliceGlobex := users.Actor{UserID: "alice", TenantID: "globex"}
	bob := users.Actor{UserID: "bob"}

	if v, err := store.Get(users.ContextWithActor(ctx, aliceAcme), "openai/gpt-5"); err != nil || v != "tenant-cred" {
		t.Errorf("alice/acme = %q %v, want tenant-cred", v, err)
	}
	if v, err := store.Get(users.ContextWithActor(ctx, aliceGlobex), "openai/gpt-5"); err != nil || v != "user-cred" {
		t.Errorf("alice/globex = %q %v, want the user-level fallback user-cred", v, err)
	}
	if v, err := store.Get(users.ContextWithActor(ctx, bob), "openai/gpt-5"); err != nil || v != "shared-cred" {
		t.Errorf("bob = %q %v, want the shared shared-cred", v, err)
	}
	if _, err := store.Get(ctx, "missing/key"); err == nil {
		t.Error("a missing secret resolved without error")
	}
}

func TestEnvNameDropsEmptyParts(t *testing.T) {
	cases := []struct{ tenant, user, key, want string }{
		{"acme", "alice", "openai/gpt-5", "ACME_ALICE_OPENAI_GPT_5"},
		{"", "alice", "openai/gpt-5", "ALICE_OPENAI_GPT_5"},
		{"", "", "openai/gpt-5", "OPENAI_GPT_5"},
		{"acme", "", "key", "ACME_KEY"},
	}
	for _, c := range cases {
		if got := envName(c.tenant, c.user, c.key); got != c.want {
			t.Errorf("envName(%q, %q, %q) = %q, want %q", c.tenant, c.user, c.key, got, c.want)
		}
	}
}

func TestEnvVarNameSanitizesNonAlnum(t *testing.T) {
	cases := []struct{ in, want string }{
		{"openai", "OPENAI"},
		{"anthropic", "ANTHROPIC"},
		{"foo-bar", "FOO_BAR"},
		{"github-personal-access-token", "GITHUB_PERSONAL_ACCESS_TOKEN"},
		{"foo.bar baz/qux", "FOO_BAR_BAZ_QUX"},
		{"a+b:c", "A_B_C"},
		{"gpt-5.1", "GPT_5_1"},
	}
	for _, c := range cases {
		if got := EnvVarName(c.in); got != c.want {
			t.Errorf("EnvVarName(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestAPIKeyEnvVarDerivesFromTheAPIKeyOnly(t *testing.T) {
	if got := APIKeyEnvVar("openai"); got != "OPENAI_API_KEY" {
		t.Errorf("APIKeyEnvVar(openai) = %q, want OPENAI_API_KEY", got)
	}
	if got := APIKeyEnvVar("foo-bar"); got != "FOO_BAR_API_KEY" {
		t.Errorf("APIKeyEnvVar(foo-bar) = %q, want FOO_BAR_API_KEY", got)
	}
}

// A model ref resolves to the credential of its API key, so both wire
// protocols and every model of one provider share one variable.
func TestModelRefEnvStoreResolvesByAPIKey(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "sk-test")
	t.Setenv("FOO_BAR_API_KEY", "fb-test")

	store := ModelRefEnvStore{Secrets: EnvSecretStore{}}
	ctx := context.Background()
	for _, ref := range []string{"openai/gpt-5", "openai/gpt-4o"} {
		v, err := store.Credential(ctx, ref)
		if err != nil || v != "sk-test" {
			t.Errorf("Credential(%q) = %q %v, want sk-test", ref, v, err)
		}
	}
	if v, err := store.Credential(ctx, "foo-bar/some-model"); err != nil || v != "fb-test" {
		t.Errorf("Credential(foo-bar/some-model) = %q %v, want fb-test", v, err)
	}
	if _, err := store.Credential(ctx, "unknown/gpt-5"); err == nil {
		t.Error("a ref whose API key has no variable resolved without error")
	}
	if _, err := store.Credential(ctx, "gpt-5"); err == nil {
		t.Error("a ref without an api segment resolved without error")
	}
}

// An MCP auth_key rides the same sanitization: the raw key is the store key,
// the env var is its sanitized form.
func TestEnvSecretStoreSanitizesMCPAuthKey(t *testing.T) {
	t.Setenv("GITHUB_PERSONAL_ACCESS_TOKEN", "ghp-test")
	v, err := EnvSecretStore{}.Get(context.Background(), "github-personal-access-token")
	if err != nil || v != "ghp-test" {
		t.Errorf("Get(github-personal-access-token) = %q %v, want ghp-test", v, err)
	}
}
