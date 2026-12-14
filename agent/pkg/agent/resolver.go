package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// AgentResolver answers which agent works an arc. It is asked inside the lease
// and after the work item has named the agent, so a failure means this worker
// owned the arc and could not build the agent for it — never that somebody
// else holds the arc.
//
// What a resolver does between calls is its own business. One that reads a
// definition from somewhere changing decides for itself when a resolved agent
// is stale; the contract is only that one arc sees one consistent agent, since
// a run that changed model or tools halfway through would be two agents
// wearing one log.
type AgentResolver interface {
	// ResolveAgent returns the spec the agent that works an arc is built from.
	// The id is the one the work item named; an implementation that cannot
	// tell its agents apart is free to ignore it, and one that can must refuse
	// an id it does not know rather than guess. The worker builds the agent
	// from the spec and caches it — see ArcWorker — so one arc sees one
	// consistent agent, since a run that changed model or tools halfway
	// through would be two agents wearing one log.
	ResolveAgent(ctx context.Context, agentID string) (AgentSpec, error)
}

// AgentSpec is what an AgentResolver answers with: the agent as data — the
// config plus one nillable field per part the loop constructor takes as an
// option — and the revision the definition was read at, so the worker can
// tell a changed definition from an unchanged one.
//
// The spec carries no options. The worker maps the fields onto the
// constructor's WithX options when it builds the loop (NewLoop, in
// arcwork.go), and reads Hooks itself to fire a work item's trigger
// continuation hooks (AfterTaskResult, AfterTaskEvent,
// AfterInterruptResponse) without touching the built loop. Process-level
// wiring that is not definition data — MCP/A2A servers, webhook dispatchers —
// stays a NewAgentLoop option for direct construction and cannot ride a
// spec.
type AgentSpec struct {
	Config   *AgentConfig
	Revision time.Time

	// Logger is the agent's own logger (WithLogging). Nil: the run takes the
	// logger from its context — the worker's, when the run came through
	// ArcWorker.Work.
	Logger *slog.Logger

	// TaskController reaches running tasks when a run brings none of its own
	// (WithAgentTaskController). Nil: none.
	TaskController common.TaskController

	// Tools, Skills, Tasks are the agent's sets (WithTools, WithSkills,
	// WithTasks). Nil means none.
	Tools  ToolSet
	Skills SkillSet
	Tasks  TaskSet

	// Interrupts are the configured interrupts (WithInterrupts). Nil or
	// empty: none.
	Interrupts []InterruptSpec

	// Hooks are the agent's extension points (WithHooks). The zero value
	// means no hooks and is valid: Hooks has func fields, so it cannot be
	// nil-checked as a whole — the build applies it unconditionally, where
	// the zero value changes nothing.
	Hooks Hooks
}

// FixedResolver answers every id with the same spec. It is the resolver a
// process with one agent shape has, and the one tests run under.
type FixedResolver struct {
	spec AgentSpec
}

// NewFixedResolver answers every id with the spec given.
func NewFixedResolver(spec AgentSpec) *FixedResolver {
	return &FixedResolver{spec: spec}
}

// ResolveAgent returns the spec, whatever the id.
func (f *FixedResolver) ResolveAgent(_ context.Context, _ string) (AgentSpec, error) {
	if f.spec.Config == nil {
		return AgentSpec{}, errors.New("no agent was given to resolve")
	}
	return f.spec, nil
}

// fixedLLMResolver answers every model ref with the one model given: the
// ModelResolver a process with a single ready client has.
type fixedLLMResolver struct{ llm LLM }

// FixedLLMResolver returns the ModelResolver that answers every ref with the
// model given, ignoring credential and media store.
func FixedLLMResolver(llm LLM) ModelResolver { return fixedLLMResolver{llm: llm} }

// ResolveModel returns the model, whatever the ref, credential and media
// store; the declared capabilities are stamped onto the client here, so every
// resolver hands out an LLM whose own defaults are the effective set.
func (r fixedLLMResolver) ResolveModel(_ context.Context, _ string, _ string, _ common.MediaStore, caps Capabilities) (LLM, error) {
	if c, ok := r.llm.(LLMClientConfig); ok {
		c.SetCapabilities(caps)
	}
	return r.llm, nil
}

// ChainResolvers answers with the first resolver that resolves the id: file
// agents and catalog agents coexist, and the first hit wins. An id no
// resolver knows is an error, never a guess.
func ChainResolvers(resolvers ...AgentResolver) AgentResolver {
	return chainResolver(resolvers)
}

type chainResolver []AgentResolver

func (c chainResolver) ResolveAgent(ctx context.Context, agentID string) (AgentSpec, error) {
	var errs []error
	for _, r := range c {
		if r == nil {
			continue
		}
		spec, err := r.ResolveAgent(ctx, agentID)
		if err == nil {
			return spec, nil
		}
		errs = append(errs, err)
	}
	return AgentSpec{}, fmt.Errorf("no resolver resolved agent %q: %w", agentID, errors.Join(errs...))
}

// FixedCompactionResolver answers every id with the same compaction. It is
// the resolver a process with one compaction already equipped has, and the
// one tests run under.
type FixedCompactionResolver struct {
	compaction *Compaction
}

// NewFixedCompactionResolver answers every id with the compaction given.
func NewFixedCompactionResolver(c *Compaction) *FixedCompactionResolver {
	return &FixedCompactionResolver{compaction: c}
}

// ResolveCompaction returns the compaction, whatever the id, actor and session.
func (f *FixedCompactionResolver) ResolveCompaction(_ context.Context, _ string, _ common.MediaStore) (*Compaction, error) {
	if f.compaction == nil {
		return nil, errors.New("no compaction was given to resolve")
	}
	return f.compaction, nil
}
