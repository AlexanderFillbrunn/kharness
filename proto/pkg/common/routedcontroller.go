package common

import (
	"context"
	"fmt"
	"strings"
)

// CombineControllers routes task operations to one controller per source
// prefix: the first path segment of the kind name ("remote/research" routes
// to "remote"). Start splits the kind name it is given; Cancel and
// ProvideInput read the kind from the address, which the call site copies
// from the log. A kind with no known prefix is an error — a task is never
// started without its source, so an unknown prefix means the log and the
// controllers disagree.
func CombineControllers(byPrefix map[string]TaskController) TaskController {
	return &routedController{byPrefix: byPrefix}
}

type routedController struct {
	byPrefix map[string]TaskController
}

func (r *routedController) controllerForKind(kind string) (TaskController, error) {
	prefix, _, _ := strings.Cut(kind, "/")
	c, ok := r.byPrefix[prefix]
	if !ok {
		return nil, fmt.Errorf("no controller for task source %q (kind %q)", prefix, kind)
	}
	return c, nil
}

func (r *routedController) Start(ctx context.Context, name string, ref TaskRef, args any) (*TaskLaunch, error) {
	c, err := r.controllerForKind(name)
	if err != nil {
		return nil, err
	}
	return c.Start(ctx, name, ref, args)
}

func (r *routedController) Cancel(ctx context.Context, addr TaskAddress, reason string) error {
	c, err := r.controllerForKind(addr.Kind)
	if err != nil {
		return err
	}
	return c.Cancel(ctx, addr, reason)
}

func (r *routedController) ProvideInput(ctx context.Context, addr TaskAddress, requestID, input string) error {
	c, err := r.controllerForKind(addr.Kind)
	if err != nil {
		return err
	}
	return c.ProvideInput(ctx, addr, requestID, input)
}
