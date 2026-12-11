package agent

import (
	"context"
	"errors"
	"fmt"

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
	// ResolveAgent returns the agent that works an arc. The id is the one the
	// work item named; an implementation that cannot tell its agents apart is
	// free to ignore it, and one that can must refuse an id it does not know
	// rather than guess.
	ResolveAgent(ctx context.Context, agentID string) (*AgentLoop, error)
}

// FixedResolver answers every id with the same agent. It is the resolver a
// process with one agent already built has, and the one tests run under.
type FixedResolver struct {
	agent *AgentLoop
}

// NewFixedResolver answers every id with the agent given.
func NewFixedResolver(agent *AgentLoop) *FixedResolver {
	return &FixedResolver{agent: agent}
}

// ResolveAgent returns the agent, whatever the id.
func (f *FixedResolver) ResolveAgent(_ context.Context, _ string) (*AgentLoop, error) {
	if f.agent == nil {
		return nil, errors.New("no agent was given to resolve")
	}
	return f.agent, nil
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

func (c chainResolver) ResolveAgent(ctx context.Context, agentID string) (*AgentLoop, error) {
	var errs []error
	for _, r := range c {
		if r == nil {
			continue
		}
		ag, err := r.ResolveAgent(ctx, agentID)
		if err == nil {
			return ag, nil
		}
		errs = append(errs, err)
	}
	return nil, fmt.Errorf("no resolver resolved agent %q: %w", agentID, errors.Join(errs...))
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
