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
