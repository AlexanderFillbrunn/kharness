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

// ToolLoader resolves tools by source and name. Sources are the keys the
// process registered — "local", an MCP server's name, … — and name is the
// tool's name within that source.
type ToolLoader interface {
	// Resolve returns one tool, or an error where the source or the name is
	// unknown — a definition that names a tool nothing holds must fail, not
	// silently offer fewer tools than it asked for.
	Resolve(ctx context.Context, source, name string) (*Tool, error)
	// All returns every tool of every source, in a fixed order.
	All(ctx context.Context) ([]*Tool, error)
	// AllFrom returns every tool of one source; an unknown source yields nil.
	AllFrom(ctx context.Context, source string) ([]*Tool, error)
}

// MapToolLoaders is the default ToolLoader: each entry serves the source it
// is keyed by, and dispatches on the source argument of Resolve.
type MapToolLoaders map[string]ToolLoader

func (m MapToolLoaders) Resolve(ctx context.Context, source, name string) (*Tool, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no tool source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapToolLoaders) All(ctx context.Context) ([]*Tool, error) {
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

func (m MapToolLoaders) AllFrom(ctx context.Context, source string) ([]*Tool, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}

// SkillLoader resolves skills by source and name, the way ToolLoader does.
type SkillLoader interface {
	Resolve(ctx context.Context, source, name string) (*Skill, error)
	All(ctx context.Context) ([]*Skill, error)
	AllFrom(ctx context.Context, source string) ([]*Skill, error)
}

// MapSkillLoaders is the default SkillLoader, dispatching on the source key.
type MapSkillLoaders map[string]SkillLoader

func (m MapSkillLoaders) Resolve(ctx context.Context, source, name string) (*Skill, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no skill source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapSkillLoaders) All(ctx context.Context) ([]*Skill, error) {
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

func (m MapSkillLoaders) AllFrom(ctx context.Context, source string) ([]*Skill, error) {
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

// TaskLoader resolves task kinds by source and name, the way ToolLoader does.
type TaskLoader interface {
	Resolve(ctx context.Context, source, name string) (*Task, error)
	All(ctx context.Context) ([]*Task, error)
	AllFrom(ctx context.Context, source string) ([]*Task, error)
}

// MapTaskLoaders is the default TaskLoader, dispatching on the source key.
type MapTaskLoaders map[string]TaskLoader

func (m MapTaskLoaders) Resolve(ctx context.Context, source, name string) (*Task, error) {
	l, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no task source %q is held by this process", source)
	}
	return l.Resolve(ctx, source, name)
}

func (m MapTaskLoaders) All(ctx context.Context) ([]*Task, error) {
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

func (m MapTaskLoaders) AllFrom(ctx context.Context, source string) ([]*Task, error) {
	l, ok := m[source]
	if !ok {
		return nil, nil
	}
	return l.All(ctx)
}
