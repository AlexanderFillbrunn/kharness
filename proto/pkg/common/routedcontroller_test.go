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
	c.cancelled = append(c.cancelled, addr.Name)
	return nil
}

func (c *recordingController) ProvideInput(ctx context.Context, addr TaskAddress, requestID, input string) error {
	c.inputs = append(c.inputs, addr.Name)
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
	if err := c.Cancel(context.Background(), TaskAddress{Name: "a/audit", ExternalRef: "x"}, "done"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := c.ProvideInput(context.Background(), TaskAddress{Name: "b/research", ExternalRef: "y"}, "r1", "in"); err != nil {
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
}

// Source names may themselves contain slashes: the longest registered prefix
// wins, so "a/b/x" routes to "a/b" and "a/y" to "a".
func TestCombineControllersNestedPrefixes(t *testing.T) {
	a := &recordingController{}
	ab := &recordingController{}
	c := CombineControllers(map[string]TaskController{"a": a, "a/b": ab})

	if _, err := c.Start(context.Background(), "a/b/x", TaskRef{ID: "t1"}, nil); err != nil {
		t.Fatalf("Start a/b/x: %v", err)
	}
	if _, err := c.Start(context.Background(), "a/y", TaskRef{ID: "t2"}, nil); err != nil {
		t.Fatalf("Start a/y: %v", err)
	}
	if len(ab.started) != 1 || ab.started[0] != "a/b/x" {
		t.Errorf("a/b started = %v, want a/b/x", ab.started)
	}
	if len(a.started) != 1 || a.started[0] != "a/y" {
		t.Errorf("a started = %v, want only a/y", a.started)
	}
	if err := c.Cancel(context.Background(), TaskAddress{Name: "a/b/x"}, ""); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if len(ab.cancelled) != 1 || len(a.cancelled) != 0 {
		t.Errorf("cancelled a=%v a/b=%v, want only a/b", a.cancelled, ab.cancelled)
	}
	if err := c.Cancel(context.Background(), TaskAddress{Name: "nowhere/x"}, ""); err == nil {
		t.Error("a cancel with an unknown prefix was accepted")
	}
}
