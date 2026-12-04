package catalog_test

import (
	"context"
	"errors"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func TestMemStoresRoundTrip(t *testing.T) {
	ctx := context.Background()
	agents := catalog.NewMemAgentStore()
	sessions := catalog.NewMemSessionStore()

	def := common.AgentDefinition{Name: "helper", Description: "d", Data: map[string]any{"tier": "gold"}}
	if err := agents.CreateAgent(ctx, def); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	got, err := agents.GetAgent(ctx, "helper")
	if err != nil {
		t.Fatalf("GetAgent: %v", err)
	}
	if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Error("timestamps were not filled in")
	}
	if got.Data["tier"] != "gold" {
		t.Errorf("Data = %v, want tier=gold", got.Data)
	}

	sess := catalog.Session{ID: "s1", Agent: "helper", Actor: users.Actor{UserID: "alice"}, Data: map[string]any{"plan": "pro"}}
	if err := sessions.CreateSession(ctx, sess); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	gotS, err := sessions.GetSession(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if gotS.OpenedAt.IsZero() {
		t.Error("OpenedAt was not filled in")
	}
	if gotS.Data["plan"] != "pro" {
		t.Errorf("Data = %v, want plan=pro", gotS.Data)
	}
}

func TestMemSessionStoreUpdateKeepsOpenedAt(t *testing.T) {
	ctx := context.Background()
	sessions := catalog.NewMemSessionStore()
	if err := sessions.CreateSession(ctx, catalog.Session{ID: "s1", Agent: "a"}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	orig, _ := sessions.GetSession(ctx, "s1")

	upd := catalog.Session{ID: "s1", Agent: "a", Modes: orig.Modes, Data: map[string]any{"k": "v"}}
	if err := sessions.UpdateSession(ctx, upd); err != nil {
		t.Fatalf("UpdateSession: %v", err)
	}
	got, err := sessions.GetSession(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if !got.OpenedAt.Equal(orig.OpenedAt) {
		t.Error("UpdateSession changed OpenedAt")
	}
	if got.Data["k"] != "v" {
		t.Errorf("Data = %v, want k=v", got.Data)
	}

	if err := sessions.UpdateSession(ctx, catalog.Session{ID: "nope", Agent: "a"}); !errors.Is(err, catalog.ErrNotFound) {
		t.Errorf("UpdateSession on a missing id = %v, want ErrNotFound", err)
	}
	if err := sessions.DeleteSession(ctx, "nope"); !errors.Is(err, catalog.ErrNotFound) {
		t.Errorf("DeleteSession on a missing id = %v, want ErrNotFound", err)
	}
}
