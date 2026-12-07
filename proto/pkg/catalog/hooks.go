package catalog

import (
	"context"
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// Op names one guarded operation for Authorize.
type Op string

const (
	OpSessionCreate  Op = "session.create"
	OpSessionRead    Op = "session.read"
	OpSessionUpdate  Op = "session.update"
	OpSessionDelete  Op = "session.delete"
	OpSessionMessage Op = "session.message"
	OpSessionCancel  Op = "session.cancel"
	OpSessionMedia   Op = "session.media"
	OpAgentRead      Op = "agent.read"
	OpAgentManage    Op = "agent.manage"
)

// ErrForbidden is the sentinel a deny maps to at the API layer. A hook error is
// not ErrForbidden — errors fail closed too, but they are errors.
var ErrForbidden = errors.New("forbidden")

// AuthorizeRequest is one authorization question: who (Actor) wants to do
// what (Op) to which target. Target is a *Session for session.* ops and a
// string agent name (or *common.AgentDefinition where the hook has it) for agent.* ops.
type AuthorizeRequest struct {
	Actor  users.Actor
	Op     Op
	Target any
}

// AuthorizeDecision is the answer: Allow, with a Reason a denial can carry.
type AuthorizeDecision struct {
	Allow  bool
	Reason string
}

// Change is what a Before* hook returns: Block refuses the operation (with a
// Reason), and Set, when non-nil, replaces the record wholesale — a hook
// (local or webhook) may return a mutated object that is used instead. The
// zero value allows and changes nothing. A session's Actor is never taken
// from Set: it is always restored from the original record.
type Change struct {
	Block  bool
	Reason string
	Set    any `json:"set,omitempty"` // *Session or *common.AgentDefinition, as the hook's target
}

// Validate checks a Change: a block must carry a reason.
func (c Change) Validate() error {
	if c.Block && c.Reason == "" {
		return errors.New("catalog: a blocking change needs a reason")
	}
	return nil
}

// MergeData merges a change's Data into a record's Data map. A key the record
// already carries is a double-set and refused — the caller must decide which
// value wins, the merge never overwrites silently.
func MergeData(into map[string]any, data map[string]any) (map[string]any, error) {
	if len(data) == 0 {
		return into, nil
	}
	if into == nil {
		into = map[string]any{}
	}
	for k, v := range data {
		if _, exists := into[k]; exists {
			return nil, fmt.Errorf("catalog: Data key %q set twice", k)
		}
		into[k] = v
	}
	return into, nil
}

// Hooks are the lifecycle and authorization customization points of the
// catalog. Every field is optional: a nil hook allows / does nothing
// (documented, and the safe default for the non-guarded After* hooks), while a
// hook ERROR on a guarded op fails closed — the operation does not happen and
// nothing is written to the log. A denial (Block, or Allow=false) likewise
// writes nothing.
type Hooks struct {
	// Authorize gates the Op. Nil allows everything.
	Authorize func(ctx context.Context, req AuthorizeRequest) (AuthorizeDecision, error)

	BeforeSessionCreate func(ctx context.Context, s *Session) (Change, error)
	AfterSessionCreate  func(ctx context.Context, s *Session)
	BeforeSessionUpdate func(ctx context.Context, s *Session) (Change, error)
	AfterSessionUpdate  func(ctx context.Context, s *Session)
	BeforeSessionDelete func(ctx context.Context, s *Session) (Change, error)
	AfterSessionDelete  func(ctx context.Context, id string)

	BeforeAgentCreate func(ctx context.Context, a *common.AgentDefinition) (Change, error)
	AfterAgentCreate  func(ctx context.Context, a *common.AgentDefinition)
	BeforeAgentUpdate func(ctx context.Context, a *common.AgentDefinition) (Change, error)
	AfterAgentUpdate  func(ctx context.Context, a *common.AgentDefinition)
	BeforeAgentDelete func(ctx context.Context, name string) (Change, error)
	AfterAgentDelete  func(ctx context.Context, name string)

	// BeforeMessage gates posting a message to a session.
	BeforeMessage func(ctx context.Context, s *Session, content string) (Change, error)
}

// OwnerAuthorize is the default Authorize: the owner of a session is its
// Actor, so every session.* op requires the requesting actor to equal it;
// agent.read is open to any authenticated actor and agent.manage is open too
// (tighter agent/tenant policy reads the records' Data — e.g. an
// owner_user_id key — in a custom hook).
func OwnerAuthorize(ctx context.Context, req AuthorizeRequest) (AuthorizeDecision, error) {
	switch req.Op {
	case OpAgentRead, OpAgentManage:
		return AuthorizeDecision{Allow: true}, nil
	}
	sess, ok := req.Target.(*Session)
	if !ok {
		return AuthorizeDecision{}, fmt.Errorf("catalog: %s target is %T, want *Session", req.Op, req.Target)
	}
	if sess.Actor == req.Actor {
		return AuthorizeDecision{Allow: true}, nil
	}
	return AuthorizeDecision{Allow: false, Reason: "the session belongs to another actor"}, nil
}
