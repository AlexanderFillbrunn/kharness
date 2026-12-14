package agent

import (
	"context"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// Tool is one callable tool: the wire metadata the model is offered, and how a
// call to it runs. The metadata is the *mcp.Tool the SDKs send; Invoke is only
// needed in this process, at the call site.
type Tool struct {
	Metadata *mcp.Tool
	Invoke   func(ctx context.Context, args any) (ToolOutcome, error)
}

// ToolResolver resolves tools by source and name. Sources are the keys the
// process registered — "local", an MCP server's name, … — and name is the
// tool's name within that source.
type ToolResolver interface {
	// Resolve returns one tool, or an error where the source or the name is
	// unknown — a definition that names a tool nothing holds must fail, not
	// silently offer fewer tools than it asked for.
	Resolve(ctx context.Context, source, name string) (*Tool, error)
	// All returns every tool of every source, in a fixed order.
	All(ctx context.Context) ([]*Tool, error)
	// ResolveFrom returns every tool of one source; an unknown source yields nil.
	ResolveFrom(ctx context.Context, source string) ([]*Tool, error)
}

// MapToolResolvers is the default ToolResolver: each entry serves the source it
// is keyed by, and dispatches on the source argument of Resolve.
type MapToolResolvers map[string]ToolResolver

func (m MapToolResolvers) Resolve(ctx context.Context, source, name string) (*Tool, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no tool source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapToolResolvers) All(ctx context.Context) ([]*Tool, error) {
	var all []*Tool
	for _, l := range m {
		tools, err := l.All(ctx)
		if err != nil {
			return nil, err
		}
		all = append(all, tools...)
	}
	return all, nil
}

func (m MapToolResolvers) ResolveFrom(ctx context.Context, source string) ([]*Tool, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}

// SkillResolver resolves skills by source and name, the way ToolResolver does.
type SkillResolver interface {
	Resolve(ctx context.Context, source, name string) (*Skill, error)
	All(ctx context.Context) ([]*Skill, error)
	ResolveFrom(ctx context.Context, source string) ([]*Skill, error)
}

// MapSkillResolvers is the default SkillResolver, dispatching on the source key.
type MapSkillResolvers map[string]SkillResolver

func (m MapSkillResolvers) Resolve(ctx context.Context, source, name string) (*Skill, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no skill source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapSkillResolvers) All(ctx context.Context) ([]*Skill, error) {
	var all []*Skill
	for _, l := range m {
		skills, err := l.All(ctx)
		if err != nil {
			return nil, err
		}
		all = append(all, skills...)
	}
	return all, nil
}

func (m MapSkillResolvers) ResolveFrom(ctx context.Context, source string) ([]*Skill, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}

// Task is one kind of async task: its metadata, how one run is started, and
// the controller that reaches the runs of this kind once they are under way.
type Task struct {
	Metadata common.TaskMetadata

	// Invoke starts one run of the kind, addressed at the runner that holds
	// it. It returns as soon as the work is under way.
	Invoke func(ctx context.Context, ref common.TaskRef, args any) (*common.TaskLaunch, error)

	// Controller reaches the running tasks of this kind: cancel, provide
	// input. The source is for finding and starting tasks; interacting with
	// running ones is the controller's job.
	Controller common.TaskController
}

// TaskResolver resolves task kinds by source and name, the way ToolResolver does.
type TaskResolver interface {
	Resolve(ctx context.Context, source, name string) (*Task, error)
	All(ctx context.Context) ([]*Task, error)
	ResolveFrom(ctx context.Context, source string) ([]*Task, error)
}

// MapTaskResolvers is the default TaskResolver, dispatching on the source key.
type MapTaskResolvers map[string]TaskResolver

func (m MapTaskResolvers) Resolve(ctx context.Context, source, name string) (*Task, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no task source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapTaskResolvers) All(ctx context.Context) ([]*Task, error) {
	var all []*Task
	for _, l := range m {
		tasks, err := l.All(ctx)
		if err != nil {
			return nil, err
		}
		all = append(all, tasks...)
	}
	return all, nil
}

func (m MapTaskResolvers) ResolveFrom(ctx context.Context, source string) ([]*Task, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}
