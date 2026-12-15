// Package ready holds the pre-built single-definition, in-process agents:
// SynchronousAgent runs every arc in the caller's goroutine, PooledAgent
// serves a pool of workers off an in-memory queue, and QueueWorkerPool
// consumes a caller-supplied queue with a pool of general-purpose inner
// workers. All are built from a Spec — the things themselves, not source
// names — and a ModelResolver, so every run gets its model client built per
// session with the session media store injected.
//
// The module imports agent, catalog and inmeminfra; never the reverse.
package ready

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/ready/pkg/builtin"
)

// Store is the log an agent runs on: write, read, and the cancel checks the
// write guard makes. inmeminfra.MemStore and common.FileStore satisfy it as
// they stand; a service's store (pginfra, redisinfra) satisfies it the same
// way.
type Store interface {
	common.EventPersistor
	common.EventSource
	common.CancelSource
}

// Agent IDs: each ready agent is single-agent by design, so the ID its work
// items and events name is static.
const (
	SynchronousAgentID = "synchronous"
	PooledAgentID      = "pooled"
)

// Spec holds the things themselves — no source names, no bindings.
type Spec struct {
	Model          string // "<source>/<name>": the resolution key for ModelResolver + secrets
	SystemPrompt   string
	Tools          agent.ToolSet         // nil: none
	Skills         agent.SkillSet        // nil: none
	Tasks          agent.TaskSet         // nil: none
	TaskController common.TaskController // reaches running tasks; nil: the run's controller only
	Interrupts     []agent.InterruptSpec
	Compaction     catalog.CompactionDefinition
}

// Option configures one ready agent. One type is shared by both
// constructors; an option that does not apply to one of them is a no-op
// there.
type Option func(optionTarget)

// optionTarget is what the options set; both agents implement it.
type optionTarget interface {
	setLogger(*slog.Logger)
	setModes(history.Modes)
	setTokenSink(common.TokenSink)
	setEventSink(common.EventSink)
	setHooks(agent.Hooks)
	setSnapshotPolicy(agent.SnapshotPolicy)
	setSecrets(common.SecretStore)
}

// WithLogger gives the agent's workers the logger their items report to.
func WithLogger(logger *slog.Logger) Option {
	return func(t optionTarget) { t.setLogger(logger) }
}

// WithModes sets how much of the log the agent's runs disclose in their
// projections. Without one, history.DefaultModes().
func WithModes(modes history.Modes) Option {
	return func(t optionTarget) { t.setModes(modes) }
}

// WithTokenSink gives the agent's arc worker somewhere to stream replies as
// they arrive.
func WithTokenSink(sink common.TokenSink) Option {
	return func(t optionTarget) { t.setTokenSink(sink) }
}

// WithEventSink gives the agent's persistor a sink every written batch is
// published to, the way common.PublishEvents does.
func WithEventSink(sink common.EventSink) Option {
	return func(t optionTarget) { t.setEventSink(sink) }
}

// WithHooks gives the agent the hooks its runs fire.
func WithHooks(hooks agent.Hooks) Option {
	return func(t optionTarget) { t.setHooks(hooks) }
}

// WithSnapshotPolicy sets when the agent's workers read the log through a
// stored fold snapshot and save one.
func WithSnapshotPolicy(policy agent.SnapshotPolicy) Option {
	return func(t optionTarget) { t.setSnapshotPolicy(policy) }
}

// WithCredentials installs a fixed SecretStore answering every key with the
// token, so the model resolves with that one credential for every actor.
// MCP/A2A keep their own stores via the agent's WithMCP/WithA2A options.
func WithCredentials(token string) Option {
	return func(t optionTarget) { t.setSecrets(fixedSecretStore{token: token}) }
}

// fixedSecretStore answers every key with the one token.
type fixedSecretStore struct{ token string }

func (s fixedSecretStore) Get(context.Context, string) (string, error) { return s.token, nil }

// core is what both ready agents are built from: the spec resolved into an
// agent config and a compaction, the workers' shared parts, and the options
// collected.
type core struct {
	store     Store
	persistor common.EventPersistor
	agentID   string
	models    agent.ModelResolver
	secrets   common.SecretStore
	media     common.MediaStoreProvider
	cancels   *inmeminfra.MemCancels

	// The infrastructure the workers run on. The ready agents default to
	// the in-memory implementations; QueueWorkerPool overrides them with
	// the caller's. A nil watcher runs without cancel watching.
	watcher      agent.CancelWatcher
	arcLease     agent.ArcLease
	sessionLease agent.SessionLease

	resolver  agent.AgentResolver
	compactor agent.CompactionResolver
	tasks     *taskSetView

	logger   *slog.Logger
	modes    history.Modes
	tokens   common.TokenSink
	events   common.EventSink
	hooks    agent.Hooks
	snapshot agent.SnapshotPolicy
}

func (c *core) setLogger(l *slog.Logger)                 { c.logger = l }
func (c *core) setModes(m history.Modes)                 { c.modes = m }
func (c *core) setTokenSink(s common.TokenSink)          { c.tokens = s }
func (c *core) setEventSink(s common.EventSink)          { c.events = s }
func (c *core) setHooks(h agent.Hooks)                   { c.hooks = h }
func (c *core) setSnapshotPolicy(p agent.SnapshotPolicy) { c.snapshot = p }
func (c *core) setSecrets(s common.SecretStore)          { c.secrets = s }

// newCore resolves a spec into the parts both agents share. The model is a
// ModelResolver, not a pre-built LLM: every run gets its client built per
// session with the session media store injected. No catalog is passed —
// the agent config is enriched with DefaultModel(spec.Model) facts, and
// spec.Compaction budgets override explicitly.
func newCore(ctx context.Context, store Store, spec Spec, agentID string, models agent.ModelResolver, media common.MediaStoreProvider, opts ...Option) (*core, error) {
	if store == nil {
		return nil, errors.New("a ready agent needs a store")
	}
	if spec.Model == "" {
		return nil, errors.New("the spec names no model")
	}
	if models == nil {
		return nil, errors.New("a ready agent needs a model resolver")
	}
	if media == nil {
		return nil, errors.New("a ready agent needs a media store provider")
	}
	c := &core{
		store:   store,
		agentID: agentID,
		models:  models,
		media:   media,
		cancels: inmeminfra.NewMemCancels(),
		tasks:   &taskSetView{spec.Tasks, spec.TaskController},
	}
	c.watcher = c.cancels
	c.arcLease = inmeminfra.NewMemArcLease()
	c.sessionLease = inmeminfra.NewMemSessionLease()
	for _, opt := range opts {
		opt(c)
	}

	// The agent is built from the config and options the spec resolves to, so
	// the resolver answers with them directly; the loop is built once here to
	// refuse a spec no agent can run, and per work item by the worker. The
	// hooks ride on the spec's Hooks field: the worker fires a work item's
	// trigger hook from them, and NewLoop applies them to the built agent.
	cfg := buildConfig(spec)
	agentOpts := append([]agent.AgentOption{agent.WithTools(spec.Tools)}, specAgentOpts(spec)...)
	agentSpec := agent.AgentSpec{Config: cfg, Options: agentOpts, Hooks: c.hooks}
	if _, err := agentSpec.NewLoop(); err != nil {
		return nil, err
	}
	c.resolver = agent.NewFixedResolver(agentSpec)
	if spec.Compaction.Method != "" {
		c.compactor = specCompactionResolver{spec: spec, models: models, secrets: c.secrets}
	}

	// The write path every producer shares: cancels guarded, IDs and
	// timestamps minted, published to the sink where one is given. Session
	// and agent are stamped per run.
	persistor := common.MintIdentity(common.GuardCancellation(store, store))
	if c.events != nil {
		persistor = common.PublishEvents(persistor, c.events)
	}
	c.persistor = persistor
	return c, nil
}

// specAgentOpts collects the agent options the spec names: its skills, tasks
// and interrupts. The hooks are no option here: they ride on the AgentSpec's
// Hooks field, which the worker reads to fire a work item's trigger hook and
// NewLoop applies to the built agent.
func specAgentOpts(spec Spec) []agent.AgentOption {
	agentOpts := []agent.AgentOption{}
	if spec.Skills != nil && len(spec.Skills.All()) > 0 {
		agentOpts = append(agentOpts, agent.WithSkills(spec.Skills))
	}
	if spec.Tasks != nil && len(spec.Tasks.All()) > 0 {
		agentOpts = append(agentOpts, agent.WithTasks(spec.Tasks, nil))
	}
	if len(spec.Interrupts) > 0 {
		agentOpts = append(agentOpts, agent.WithInterrupts(spec.Interrupts))
	}
	return agentOpts
}

// buildConfig enriches a spec into the agent config the loop runs on:
// DefaultModel facts for the spec's model (the default context window), with
// the spec's compaction budgets overriding the defaults explicitly.
func buildConfig(spec Spec) *agent.AgentConfig {
	model := catalog.DefaultModel(spec.Model)
	cfg := &agent.AgentConfig{SystemPrompt: spec.SystemPrompt, Model: model}
	if c := spec.Compaction; c.Method != "" {
		cfg.Compaction = agent.CompactionConfig{
			Enabled:      true,
			LowerBudget:  orDefault(c.LowerBudget, model.ContextWindow*3/4),
			HigherBudget: orDefault(c.HigherBudget, model.ContextWindow-agent.ContextWindowReserve),
			TranscriptLimits: agent.TranscriptLimits{
				KeepRecentTokens:   orDefault(c.KeepRecentTokens, agent.DefaultKeepRecentTokens),
				MaxToolResultChars: orDefault(c.MaxToolResultChars, agent.DefaultMaxToolResultChars),
				ArcThresholdTokens: orDefault(c.ArcThresholdTokens, agent.DefaultArcThresholdTokens),
			},
		}
	}
	return cfg
}

// specCompactionResolver equips the compaction worker per session from the
// spec: the compactor the method names, built through the catalog's
// definition-based builder with the model resolved lazily — only the llm and
// provider branches touch the resolver, prune resolves nothing.
type specCompactionResolver struct {
	spec    Spec
	models  agent.ModelResolver
	secrets common.SecretStore
}

// ResolveCompaction returns the compaction for the context's actor and the
// session's media store.
func (r specCompactionResolver) ResolveCompaction(ctx context.Context, _ string, sessionMedia common.MediaStore) (*agent.Compaction, error) {
	modelRef := r.spec.Compaction.Model
	if modelRef == "" {
		modelRef = r.spec.Model
	}
	return catalog.NewCompactor(ctx, r.spec.Compaction, modelRef, catalog.ModelSource{Models: r.models, Secrets: r.secrets}, sessionMedia)
}

// modesOrDefault returns the configured modes, or history.DefaultModes().
func (c *core) modesOrDefault() history.Modes {
	if c.modes != (history.Modes{}) {
		return c.modes
	}
	return history.DefaultModes()
}

// arcWorker builds one arc worker over the parts given: the resolver names the
// agent loop the runs happen on, the lease keeps two runs off one arc, and
// the starter is where a due compaction is handed over.
func (c *core) arcWorker(starter agent.CompactionStarter, resolver agent.AgentResolver, lease agent.ArcLease) (*agent.ArcWorker, error) {
	opts := []agent.ArcWorkerOption{
		agent.WithCompactionStarter(starter),
	}
	if c.watcher != nil {
		opts = append(opts, agent.WithCancelWatcher(c.watcher))
	}
	if c.logger != nil {
		opts = append(opts, agent.WithLogger(c.logger))
	}
	if c.modes != (history.Modes{}) {
		opts = append(opts, agent.WithModes(c.modes))
	}
	if c.tokens != nil {
		opts = append(opts, agent.WithTokenSink(c.tokens))
	}
	if spec := c.tasks; spec != nil {
		opts = append(opts, agent.WithTaskController(spec))
	}
	if c.snapshot.Enabled {
		opts = append(opts, agent.WithSnapshotPolicy(c.snapshot))
	}
	return agent.NewArcWorker(c.persistor, c.store, resolver, lease, c.media, c.models, c.secrets, opts...)
}

// compactionWorker builds the compaction worker when the spec names a
// compaction method; nil otherwise.
func (c *core) compactionWorker(queue common.WorkEnqueuer) (*agent.CompactionWorker, error) {
	if c.compactor == nil {
		return nil, nil
	}
	opts := []agent.CompactionWorkerOption{}
	if c.logger != nil {
		opts = append(opts, agent.WithCompactionLogger(c.logger))
	}
	if c.snapshot.Enabled {
		opts = append(opts, agent.WithCompactionSnapshotPolicy(c.snapshot))
	}
	return agent.NewCompactionWorker(c.persistor, c.store, c.compactor, c.sessionLease, queue, c.modesOrDefault(), c.media, opts...)
}

// orDefault returns value where the spec set one, and fallback where it left
// it at zero. A negative value is not "unset": -1 is the explicit marker for
// a disabled limit, and it travels through as it is.
func orDefault(value, fallback int) int {
	if value != 0 {
		return value
	}
	return fallback
}

// taskSetView presents selected tasks as the TaskSet/TaskController the worker
// and ingress expect: metadata by name, starts routed to the task's own
// Invoke, running-task operations routed to its controller.
type taskSetView struct {
	set agent.TaskSet
	ctl common.TaskController
}

func (s taskSetView) All() []common.TaskMetadata {
	out := make([]common.TaskMetadata, 0, len(s.set.All()))
	for _, t := range s.set.All() {
		out = append(out, t.Metadata)
	}
	return out
}

func (s taskSetView) Get(name string) (common.TaskMetadata, bool) {
	if t, ok := s.set.Get(name); ok {
		return t.Metadata, true
	}
	return common.TaskMetadata{}, false
}

func (s taskSetView) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	if _, ok := s.set.Get(name); ok {
		return s.ctl.Start(ctx, name, ref, args)
	}
	return nil, fmt.Errorf("task not selected: %s", name)
}

func (s taskSetView) controller() common.TaskController {
	return s.ctl
}

func (s taskSetView) Cancel(ctx context.Context, addr common.TaskAddress, reason string) error {
	return s.controller().Cancel(ctx, addr, reason)
}

func (s taskSetView) ProvideInput(ctx context.Context, addr common.TaskAddress, requestID, input string) error {
	return s.controller().ProvideInput(ctx, addr, requestID, input)
}

// BuiltinResolver returns the builtin tool set (read/write/edit/bash/grep/find/ls,
// mirroring Pi) as one tool source, rooted at cwd. Register it in a
// MapToolResolvers under builtin.SourceName alongside any local tools.
func BuiltinResolver(cwd string) agent.ToolResolver {
	return builtin.Resolver(cwd)
}
