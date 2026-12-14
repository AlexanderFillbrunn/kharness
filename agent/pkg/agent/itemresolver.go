package agent

import (
	"context"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

)

// Tool is one callable tool: the wire metadata the model is offered, and how a
// call to it runs. The metadata is the *mcp.Tool the SDKs send; Invoke is only
// needed in this process, at the call site.
type Tool struct {
	Metadata *mcp.Tool
	Invoke   func(ctx context.Context, args any) (ToolOutcome, error)
}

// Resolver resolves items by source and name. Sources are the keys the
// process registered — "local", an MCP server's name, … — and name is the
// item's name within that source.
type Resolver[T any] interface {
	// Resolve returns one item, or an error where the source or the name is
	// unknown — a definition that names an item nothing holds must fail, not
	// silently offer fewer items than it asked for.
	Resolve(ctx context.Context, source, name string) (*T, error)
	// ResolveFrom returns every item of one source; an unknown source yields nil.
	ResolveFrom(ctx context.Context, source string) ([]*T, error)
	// All returns every item of every source, in a fixed order.
	All(ctx context.Context) ([]*T, error)
}

// ToolResolver resolves tools by source and name.
type ToolResolver = Resolver[Tool]

// SkillResolver resolves skills by source and name.
type SkillResolver = Resolver[Skill]

// TaskResolver resolves task kinds by source and name.
type TaskResolver = Resolver[Task]

// MapResolver is the default Resolver: each entry serves the source it is
// keyed by, and dispatches on the source argument of Resolve.
type MapResolver[T any] map[string]Resolver[T]

func (m MapResolver[T]) Resolve(ctx context.Context, source, name string) (*T, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapResolver[T]) All(ctx context.Context) ([]*T, error) {
	var all []*T
	for _, l := range m {
		items, err := l.All(ctx)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
	}
	return all, nil
}

func (m MapResolver[T]) ResolveFrom(ctx context.Context, source string) ([]*T, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}

// MapToolResolvers dispatches tool resolution by source key.
type MapToolResolvers = MapResolver[Tool]

// MapSkillResolvers dispatches skill resolution by source key.
type MapSkillResolvers = MapResolver[Skill]

// MapTaskResolvers dispatches task resolution by source key.
type MapTaskResolvers = MapResolver[Task]
