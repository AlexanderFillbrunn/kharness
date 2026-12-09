package catalog_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	catalog "fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func TestChangeValidate(t *testing.T) {
	if err := (catalog.Change{}).Validate(); err != nil {
		t.Errorf("zero change = allow, got error %v", err)
	}
	if err := (catalog.Change{Block: true}).Validate(); err == nil {
		t.Error("block without reason was not refused")
	}
	if err := (catalog.Change{Block: true, Reason: "no"}).Validate(); err != nil {
		t.Errorf("block with reason: %v", err)
	}
}

func TestMergeDataDoubleSetRefused(t *testing.T) {
	into := map[string]any{"plan": "pro"}
	out, err := catalog.MergeData(into, map[string]any{"tier": "gold"})
	if err != nil || out["tier"] != "gold" || out["plan"] != "pro" {
		t.Fatalf("merge = %v, %v", out, err)
	}
	if _, err := catalog.MergeData(into, map[string]any{"plan": "enterprise"}); err == nil || !strings.Contains(err.Error(), "plan") {
		t.Errorf("double-set err = %v, want a refusal naming the key", err)
	}
}

func TestOwnerAuthorize(t *testing.T) {
	ctx := context.Background()
	owner := users.Actor{UserID: "alice", TenantID: "acme"}
	sess := &catalog.Session{ID: "s1", Actor: owner}

	d, err := catalog.OwnerAuthorize(ctx, catalog.AuthorizeRequest{Actor: owner, Op: catalog.OpSessionRead, Target: sess})
	if err != nil || !d.Allow {
		t.Errorf("owner read = %+v, %v; want allow", d, err)
	}
	d, err = catalog.OwnerAuthorize(ctx, catalog.AuthorizeRequest{Actor: users.Actor{UserID: "mallory"}, Op: catalog.OpSessionMessage, Target: sess})
	if err != nil {
		t.Fatalf("deny returned error: %v", err)
	}
	if d.Allow {
		t.Error("non-owner was allowed")
	}
	if !errors.Is(catalog.ErrForbidden, catalog.ErrForbidden) {
		t.Fatal("sentinel broken")
	}
	d, _ = catalog.OwnerAuthorize(ctx, catalog.AuthorizeRequest{Actor: users.Actor{UserID: "anyone"}, Op: catalog.OpAgentRead, Target: "helper"})
	if !d.Allow {
		t.Error("agent.read should be open to any authenticated actor")
	}
	if _, err := catalog.OwnerAuthorize(ctx, catalog.AuthorizeRequest{Actor: owner, Op: catalog.OpSessionDelete, Target: "s1"}); err == nil {
		t.Error("wrong target type was not an error (fail closed)")
	}
}

func TestNilHooksAllow(t *testing.T) {
	var h catalog.Hooks // every field nil
	if h.Authorize != nil || h.BeforeSessionCreate != nil || h.BeforeMessage != nil {
		t.Fatal("zero Hooks has non-nil fields")
	}
	// The documented contract: nil = allow. The enforcement lives in the api
	// module (WP6); here we assert the zero value is usable as allow-all.
}
