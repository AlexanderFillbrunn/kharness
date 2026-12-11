package catalog

import (
	"context"
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// ModelSource is the model-resolution inputs the definition-based compactor
// builder needs: the resolver, the facts catalog (nil means DefaultModel
// facts), and the secret store the credential is read from.
type ModelSource struct {
	Models  agent.ModelResolver
	Catalog ModelLookup
	Secrets common.SecretStore
}

// NewCompactor builds the compaction a definition's compaction block names:
// the compactor the method names plus the stamp for the COMPACTED record.
// The model is resolved lazily — only the llm and provider branches touch
// it; prune resolves nothing (no model, no credential, no catalog).
//
// modelRef is whatever ref the caller chose — the block's own model where it
// names one, else the agent's; the defaulting policy is the caller's, not the
// builder's. The limits come from the definition's fields with the exported
// agent.Default* fallbacks and need no model facts: the context window feeds
// only the agent config's budget defaults, never the compactor.
func NewCompactor(ctx context.Context, c CompactionDefinition, modelRef string, src ModelSource, media common.MediaStore) (*agent.Compaction, error) {
	method := c.Method
	if method == "" {
		return nil, errors.New("the definition names no compaction method")
	}
	limits := transcriptLimits(c)
	switch method {
	case agent.CompactionMethodPrune:
		return &agent.Compaction{Compactor: agent.NewPruneCompactor(limits), Method: method}, nil
	case agent.CompactionMethodLLM:
		llm, caps, err := resolveModelRef(ctx, modelRef, src, media)
		if err != nil {
			return nil, err
		}
		return &agent.Compaction{Compactor: agent.NewLLMCompactor(llm, media, limits, caps), Method: method, ModelRef: modelRef}, nil
	case agent.CompactionMethodProvider:
		llm, caps, err := resolveModelRef(ctx, modelRef, src, media)
		if err != nil {
			return nil, err
		}
		return &agent.Compaction{Compactor: agent.NewProviderCompactor(llm, limits, caps), Method: method, ModelRef: modelRef}, nil
	default:
		return nil, fmt.Errorf("unknown compaction method %q", method)
	}
}

// transcriptLimits derives the compaction limits from the definition's fields
// with the exported agent.Default* fallbacks. The catalog layer derives them
// once from the definition and hands them to both the run and the compactor —
// single source, two consumers.
func transcriptLimits(c CompactionDefinition) agent.TranscriptLimits {
	return agent.TranscriptLimits{
		KeepRecentTokens:   orDefault(c.KeepRecentTokens, agent.DefaultKeepRecentTokens),
		MaxToolResultChars: orDefault(c.MaxToolResultChars, agent.DefaultMaxToolResultChars),
		ArcThresholdTokens: orDefault(c.ArcThresholdTokens, agent.DefaultArcThresholdTokens),
	}
}

// resolveModelRef resolves one model ref for one compaction: the credential
// is read for the actor on the context, under the ref as the opaque secret
// key, and the session media store is built into the client. It also returns
// the model's effective capabilities — the client's own defaults layered
// under the catalog's per-ref declaration, the same merge a run performs.
func resolveModelRef(ctx context.Context, ref string, src ModelSource, sessionMedia common.MediaStore) (agent.LLM, agent.Capabilities, error) {
	var credential string
	if src.Secrets != nil {
		var err error
		credential, err = src.Secrets.Get(ctx, ref)
		if err != nil {
			return nil, agent.Capabilities{}, fmt.Errorf("resolve the credential for %s as %s: %w", ref, users.ActorFrom(ctx).String(), err)
		}
	}
	modelCaps := LookupModel(src.Catalog, ref).Capabilities
	llm, err := src.Models.ResolveModel(ctx, ref, credential, sessionMedia, modelCaps)
	if err != nil {
		return nil, agent.Capabilities{}, err
	}
	// The resolver layered the model's declaration over the client's own
	// defaults at construction; resolvers that ignore capabilities still get
	// the merge here, so the effective set is right either way.
	caps := llm.DefaultCapabilities().Or(modelCaps)
	return llm, caps, nil
}

// orDefault returns value where the definition set one, and fallback where it
// left it at zero. A negative value is not "unset": -1 is the explicit marker
// for a disabled limit, and it travels through as it is.
func orDefault(value, fallback int) int {
	if value != 0 {
		return value
	}
	return fallback
}
