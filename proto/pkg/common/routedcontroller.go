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
	// Match a registered prefix, longest first. Prefixes and names may both
	// contain slashes; the registered set disambiguates — a full name that
	// two (source, name) pairs produce is refused as a duplicate at build.
	best := ""
	for prefix := range r.byPrefix {
		if prefix != "" && strings.HasPrefix(kind, prefix+SourceSeparator) && len(prefix) > len(best) {
			best = prefix
		}
	}
	if best == "" {
		return nil, fmt.Errorf("no controller for task source of kind %q", kind)
	}
	return r.byPrefix[best], nil
}

func (r *routedController) Start(ctx context.Context, name string, ref TaskRef, args any) (*TaskLaunch, error) {
	c, err := r.controllerForKind(name)
	if err != nil {
		return nil, err
	}
	return c.Start(ctx, name, ref, args)
}

func (r *routedController) Cancel(ctx context.Context, addr TaskAddress, reason string) error {
	c, err := r.controllerForKind(addr.Name)
	if err != nil {
		return err
	}
	return c.Cancel(ctx, addr, reason)
}

func (r *routedController) ProvideInput(ctx context.Context, addr TaskAddress, requestID, input string) error {
	c, err := r.controllerForKind(addr.Name)
	if err != nil {
		return err
	}
	return c.ProvideInput(ctx, addr, requestID, input)
}
