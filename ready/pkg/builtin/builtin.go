// Package builtin is the builtin tool set mirroring Pi's (badlogic/pi-mono
// packages/coding-agent/src/core/tools): read, write, edit, bash, grep, find,
// ls. Each tool is an agent.Tool — wire metadata plus an Invoke — and the
// package registers as one source of a MapToolResolvers under "builtin".
package builtin

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// SourceName is the key the builtin set registers under.
const SourceName = "builtin"

// Resolver returns the builtin tools as a single-source agent.ToolResolver,
// rooted at cwd. It answers as one source: the source argument is the key it
// is registered under in a MapToolResolvers and is ignored here.
func Resolver(cwd string) agent.ToolResolver { return resolver{cwd: cwd} }

type resolver struct{ cwd string }

func (r resolver) tools() []*agent.Tool {
	return []*agent.Tool{
		readTool(r.cwd),
		writeTool(r.cwd),
		editTool(r.cwd),
		bashTool(r.cwd),
		grepTool(r.cwd),
		findTool(r.cwd),
		lsTool(r.cwd),
	}
}

func (r resolver) Resolve(_ context.Context, _, name string) (*agent.Tool, error) {
	for _, t := range r.tools() {
		if t.Metadata.Name == name {
			return t, nil
		}
	}
	return nil, fmt.Errorf("builtin holds no tool %s", name)
}

func (r resolver) All(context.Context) ([]*agent.Tool, error) { return r.tools(), nil }

// ResolveFrom implements agent.ToolResolver: this resolver is one source, so
// it returns all of its tools whatever the source argument.
func (r resolver) ResolveFrom(ctx context.Context, _ string) ([]*agent.Tool, error) {
	return r.All(ctx)
}
