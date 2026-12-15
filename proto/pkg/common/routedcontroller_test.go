package common

import (
	"context"
	"testing"
)

type recordingController struct {
	started   []string
	cancelled []string
	inputs    []string
}

func (c *recordingController) Start(ctx context.Context, name string, ref TaskRef, args any) (*TaskLaunch, error) {
	c.started = append(c.started, name)
	return &TaskLaunch{ExternalRef: "ext-" + name}, nil
}

func (c *recordingController) Cancel(ctx context.Context, addr TaskAddress, reason string) error {
	c.cancelled = append(c.cancelled, addr.Kind)
	return nil
}

func (c *recordingController) ProvideInput(ctx context.Context, addr TaskAddress, requestID, input string) error {
	c.inputs = append(c.inputs, addr.Kind)
	return nil
}

func TestCombineControllersRoutesByPrefix(t *testing.T) {
	a := &recordingController{}
	b := &recordingController{}
	c := CombineControllers(map[string]TaskController{"a": a, "b": b})

	if _, err := c.Start(context.Background(), "b/research", TaskRef{ID: "t1"}, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(a.started) != 0 || len(b.started) != 1 || b.started[0] != "b/research" {
		t.Errorf("started a=%v b=%v, want only b to start b/research", a.started, b.started)
	}
	if err := c.Cancel(context.Background(), TaskAddress{Kind: "a/audit", ExternalRef: "x"}, "done"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := c.ProvideInput(context.Background(), TaskAddress{Kind: "b/research", ExternalRef: "y"}, "r1", "in"); err != nil {
		t.Fatalf("ProvideInput: %v", err)
	}
	if len(a.cancelled) != 1 || a.cancelled[0] != "a/audit" || len(b.inputs) != 1 || b.inputs[0] != "b/research" {
		t.Errorf("a.cancelled=%v b.inputs=%v, want a/audit cancelled and b/research answered", a.cancelled, b.inputs)
	}
	// Names may contain slashes beyond the prefix: routing strips the known
	// prefix, it does not split.
	if _, err := c.Start(context.Background(), "b/deep/nested", TaskRef{ID: "t3"}, nil); err != nil {
		t.Fatalf("Start with a slashed name: %v", err)
	}
	if len(b.started) != 2 || b.started[1] != "b/deep/nested" {
		t.Errorf("b.started = %v, want b/deep/nested routed to b", b.started)
	}
	if _, err := c.Start(context.Background(), "nowhere/x", TaskRef{ID: "t2"}, nil); err == nil {
		t.Error("a kind with an unknown prefix was started")
	}
	if err := c.Cancel(context.Background(), TaskAddress{Kind: "nowhere/x"}, ""); err == nil {
		t.Error("a cancel with an unknown prefix was accepted")
	}
}
