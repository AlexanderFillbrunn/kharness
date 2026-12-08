package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
	"github.com/modelcontextprotocol/go-sdk/mcp"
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
// ModelResolver a process with a single ready client has, and the one a
// Local wraps its model in — a Local stays free of resolvers.
type fixedLLMResolver struct{ llm LLM }

// FixedLLMResolver returns the ModelResolver that answers every ref with the
// model given, ignoring credential and session.
func FixedLLMResolver(llm LLM) ModelResolver { return fixedLLMResolver{llm: llm} }

// ResolveModel returns the model, whatever the ref, actor and session.
func (r fixedLLMResolver) ResolveModel(context.Context, string, string, common.MediaStore, string) (LLM, error) {
	return r.llm, nil
}

// resolveRunModel resolves one run's model from a definition: the credential
// is read for the actor given, under the model ref as the opaque secret key,
// and the session media store is built into the client. The catalog's task
// role is applied where the model declares one.
func resolveRunModel(ctx context.Context, def common.AgentDefinition, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, actor users.Actor, sessionMedia common.MediaStore) (LLM, error) {
	if def.Model == "" {
		return nil, errors.New("the definition names no model to ask")
	}
	return resolveModelRef(ctx, def.Model, models, modelCatalog, secrets, actor, sessionMedia)
}

// resolveModelRef resolves one model ref for one run: the credential is read
// for the actor given, under the ref as the opaque secret key, and the
// session media store is built into the client. The catalog's task role is
// applied where the model declares one.
func resolveModelRef(ctx context.Context, ref string, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, actor users.Actor, sessionMedia common.MediaStore) (LLM, error) {
	var credential string
	if secrets != nil {
		var err error
		credential, err = secrets.Get(ctx, actor, ref)
		if err != nil {
			return nil, fmt.Errorf("resolve the credential for %s as %s: %w", ref, actor.String(), err)
		}
	}
	// The task role travels into construction: the factory applies it as an
	// option, so a client that cannot carry the role fails to build rather
	// than being mutated after the fact.
	role := LookupModel(modelCatalog, ref).DefaultTaskRole
	return models.ResolveModel(ctx, ref, credential, sessionMedia, role)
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

// FixedCompactionResolver answers every id with the same compaction plan. It
// is the resolver a process with one compaction already equipped has, and the
// one tests run under.
type FixedCompactionResolver struct {
	plan *CompactionPlan
}

// NewFixedCompactionResolver answers every id with the plan given.
func NewFixedCompactionResolver(plan *CompactionPlan) *FixedCompactionResolver {
	return &FixedCompactionResolver{plan: plan}
}

// ResolveCompaction returns the plan, whatever the id, actor and session.
func (f *FixedCompactionResolver) ResolveCompaction(_ context.Context, _ string, _ users.Actor, _ common.MediaStore) (*CompactionPlan, error) {
	if f.plan == nil {
		return nil, errors.New("no compaction plan was given to resolve")
	}
	return f.plan, nil
}

// FileResolver builds an agent from a settings file. It ignores the agent id:
// every id names the one agent the file describes, which is what local
// testing wants and nothing a deployed resolver would promise.
//
// The file is read again when it changes, and not before: the mod time is
// what the resolver remembers, so editing the prompt, the model or the tools
// between one arc and the next takes effect on the next arc without anything
// watching the file.
type FileResolver struct {
	path         string
	toolSources  map[string]ToolProvider
	skillSources map[string]SkillSource
	taskSources  map[string]TaskSource
	models       ModelResolver
	catalog      ModelCatalog
	secrets      common.SecretStore
	options      []AgentOption

	mu      sync.Mutex
	modTime time.Time
	agent   *AgentLoop
}

// NewFileResolver reads an agent definition from the file at path, building
// its agent from the tool sources, the skill sources, the task sources, the
// model resolver, the model catalog, the secret store and the options given,
// which are the parts a file cannot supply.
func NewFileResolver(path string, toolSources map[string]ToolProvider, skillSources map[string]SkillSource, taskSources map[string]TaskSource, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, options ...AgentOption) *FileResolver {
	return &FileResolver{path: path, toolSources: toolSources, skillSources: skillSources, taskSources: taskSources, models: models, catalog: modelCatalog, secrets: secrets, options: options}
}

// ResolveAgent returns the agent the settings file describes, reading it
// again only if it changed since the last read.
func (f *FileResolver) ResolveAgent(ctx context.Context, _ string) (*AgentLoop, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	info, err := os.Stat(f.path)
	if err != nil {
		return nil, fmt.Errorf("read agent definition %s: %w", f.path, err)
	}
	if f.agent != nil && !info.ModTime().After(f.modTime) {
		return f.agent, nil
	}

	def, err := f.loadDefinition()
	if err != nil {
		return nil, err
	}

	agent, err := buildAgent(ctx, def, f.toolSources, f.skillSources, f.taskSources, f.models, f.catalog, f.secrets, f.options...)
	if err != nil {
		return nil, fmt.Errorf("the agent in %s does not build: %w", f.path, err)
	}
	f.modTime = info.ModTime()
	f.agent = agent
	return agent, nil
}

// loadDefinition reads and parses the settings file. The caller holds f.mu.
func (f *FileResolver) loadDefinition() (common.AgentDefinition, error) {
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return common.AgentDefinition{}, fmt.Errorf("read agent definition %s: %w", f.path, err)
	}
	var def common.AgentDefinition
	if err := json.Unmarshal(raw, &def); err != nil {
		return common.AgentDefinition{}, fmt.Errorf("parse agent definition %s: %w", f.path, err)
	}
	return def, nil
}

// ResolveCompaction equips a compaction under any agent this resolver
// describes: the compactor the definition's method names and the limits the
// cut and the projection are drawn under, taken from the same enriched
// CompactionConfig the agent runs on. It reads the same file as ResolveAgent
// and never builds the agent, so a process that only compacts pays for
// neither its tools nor its prompt — only a compactor's model client, when
// the method is "llm".
func (f *FileResolver) ResolveCompaction(ctx context.Context, _ string, actor users.Actor, sessionMedia common.MediaStore) (*CompactionPlan, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	def, err := f.loadDefinition()
	if err != nil {
		return nil, err
	}
	return compactionPlan(ctx, def, f.models, f.catalog, f.secrets, actor, sessionMedia)
}

// compactionPlan resolves a definition's compaction block into the worker's
// plan: the compactor the method names and the limits from the enriched
// config, which is built without instantiating any agent.
func compactionPlan(ctx context.Context, def common.AgentDefinition, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, actor users.Actor, sessionMedia common.MediaStore) (*CompactionPlan, error) {
	if def.Compaction.Method == "" {
		return nil, errors.New("the definition names no compaction method")
	}
	provider, err := resolveRunModel(ctx, def, models, modelCatalog, secrets, actor, sessionMedia)
	if err != nil {
		return nil, err
	}
	compactor, err := buildCompactor(ctx, def.Compaction, provider, models, modelCatalog, secrets, actor, sessionMedia)
	if err != nil {
		return nil, err
	}
	cfg := enrichConfig(def, LookupModel(modelCatalog, def.Model))
	return &CompactionPlan{
		Compactor: compactor,
		Limits:    cfg.Compaction.TranscriptLimits,
	}, nil
}

// buildAgent turns a definition into the agent that runs it, using the
// sources the process holds. Shared by FileResolver and CatalogResolver.
func buildAgent(ctx context.Context, def common.AgentDefinition, toolSources map[string]ToolProvider, skillSources map[string]SkillSource, taskSources map[string]TaskSource, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, options ...AgentOption) (*AgentLoop, error) {
	if def.Model == "" {
		return nil, errors.New("the definition names no model to ask")
	}
	tools, err := SelectTools(def.Tools, toolSources)
	if err != nil {
		return nil, err
	}
	opts := options
	if len(def.Skills) > 0 {
		skills, err := SelectSkills(def.Skills, skillSources)
		if err != nil {
			return nil, err
		}
		opts = append(slices.Clone(opts), WithSkills(skills))
	}
	if len(def.Tasks) > 0 {
		tasks, err := SelectTasks(def.Tasks, taskSources)
		if err != nil {
			return nil, err
		}
		opts = append(slices.Clone(opts), WithTasks(tasks))
	}
	if len(def.Interrupts) > 0 {
		opts = append(slices.Clone(opts), WithInterrupts(def.Interrupts))
	}
	config := enrichConfig(def, LookupModel(modelCatalog, def.Model))

	// The model is not resolved here: the worker resolves one per run, with
	// the run's actor and session (ResolveModel). The compactor the method
	// names is not built here either: the agent only checks budgets and
	// writes records, and ResolveCompaction equips the worker.
	return NewAgentLoop(config, tools, opts...)
}

// enrichConfig resolves a definition into the enriched AgentConfig handed to
// NewAgentLoop: the model's catalog facts and the compaction budgets defaulted
// from its context window. It builds no clients and no agent.
func enrichConfig(def common.AgentDefinition, model Model) *AgentConfig {
	config := &AgentConfig{SystemPrompt: def.SystemPrompt, Model: model}
	compaction := def.Compaction
	if compaction.Method != "" {
		// The method names which compactor the worker resolves, not the
		// agent: the agent's config only records that compaction is on.
		config.Compaction = CompactionConfig{
			Enabled:     true,
			LowerBudget: orDefault(compaction.LowerBudget, model.ContextWindow*3/4),
			TranscriptLimits: TranscriptLimits{
				KeepRecentTokens:   orDefault(compaction.KeepRecentTokens, DefaultKeepRecentTokens),
				MaxToolResultChars: orDefault(compaction.MaxToolResultChars, DefaultMaxToolResultChars),
				ArcThresholdTokens: orDefault(compaction.ArcThresholdTokens, DefaultArcThresholdTokens),
			},
		}
		// The higher budget sits just below the context window, leaving a
		// reserve for one more tool result.
		config.Compaction.HigherBudget = orDefault(compaction.HigherBudget, model.ContextWindow-ContextWindowReserve)
	}
	return config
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

// buildCompactor builds the compactor a method names. The LLM method may name
// its own model as "<source>/<name>", defaulting to the agent's; the provider
// method uses the agent's client and needs an endpoint on it.
func buildCompactor(ctx context.Context, compaction common.CompactionDefinition, agentLLM LLM, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, actor users.Actor, sessionMedia common.MediaStore) (Compactor, error) {
	switch compaction.Method {
	case CompactionMethodPrune:
		return PruneCompactor{}, nil
	case CompactionMethodLLM:
		llm := agentLLM
		if compaction.Model != "" {
			provider, err := resolveModelRef(ctx, compaction.Model, models, modelCatalog, secrets, actor, sessionMedia)
			if err != nil {
				return nil, err
			}
			llm = provider
		}
		transcriptLLM, ok := llm.(TranscriptLLM)
		if !ok {
			return nil, fmt.Errorf("the model %T cannot be called over a transcript to summarise one", llm)
		}
		return &LLMCompactor{LLM: transcriptLLM}, nil
	case CompactionMethodProvider:
		return &ProviderCompactor{LLM: agentLLM}, nil
	default:
		return nil, fmt.Errorf("unknown compaction method %q", compaction.Method)
	}
}

// SelectTools turns the tools a definition names into the provider that
// offers exactly those, in the order they are named, each run by the source
// that holds it.
//
// A binding naming a source the process does not hold, or a tool its source
// does not, is refused rather than skipped: a definition that silently offered
// fewer tools than it asked for would have the model plan around tools that
// do not exist. The same goes for a tool named twice, since the model picks
// by name and the agent routes by name, so one name must mean one tool.
func SelectTools(bindings []common.ToolBinding, sources map[string]ToolProvider) (ToolProvider, error) {
	selected := selectedTools{order: []string{}, byName: map[string]ToolProvider{}}
	for _, ref := range bindings {
		source, ok := sources[ref.Source]
		if !ok {
			return nil, fmt.Errorf("no tool source %s is held by this process", ref.Source)
		}
		if _, ok := source.Get(ref.Name); !ok {
			return nil, fmt.Errorf("tool source %s holds no tool %s", ref.Source, ref.Name)
		}
		if _, taken := selected.byName[ref.Name]; taken {
			return nil, fmt.Errorf("tool %s is named twice", ref.Name)
		}
		selected.byName[ref.Name] = source
		selected.order = append(selected.order, ref.Name)
	}
	return selected, nil
}

// selectedTools offers the tools a definition named, each answered by the
// source that holds it.
type selectedTools struct {
	order  []string
	byName map[string]ToolProvider
}

func (s selectedTools) All() []*mcp.Tool {
	tools := make([]*mcp.Tool, 0, len(s.order))
	for _, name := range s.order {
		if tool, ok := s.byName[name].Get(name); ok {
			tools = append(tools, tool)
		}
	}
	return tools
}

func (s selectedTools) Get(tool string) (*mcp.Tool, bool) {
	source, ok := s.byName[tool]
	if !ok {
		return nil, false
	}
	return source.Get(tool)
}

// Invoke runs a selected tool on the source that holds it. A tool the
// definition did not name is not offered to the model, so a call for one is
// refused here rather than reaching a source the definition said nothing
// about.
func (s selectedTools) Invoke(ctx context.Context, name string, args any) (ToolOutcome, error) {
	source, ok := s.byName[name]
	if !ok {
		return ToolOutcome{}, fmt.Errorf("tool not selected: %s", name)
	}
	return source.Invoke(ctx, name, args)
}

// SelectSkills turns the skills a definition names into the set that offers
// exactly those, in the order they are named, each held by the source that
// names it. It refuses what it cannot resolve, for the same reasons
// SelectTools does: a definition that silently offered fewer skills than it
// asked for would have the model plan around skills that do not exist, and one
// name must mean one skill.
func SelectSkills(bindings []common.SkillBinding, sources map[string]SkillSource) (SkillSet, error) {
	selected := selectedSkills{order: []string{}, byName: map[string]SkillSource{}}
	for _, ref := range bindings {
		source, ok := sources[ref.Source]
		if !ok {
			return nil, fmt.Errorf("no skill source %s is held by this process", ref.Source)
		}
		if _, ok := source.Get(ref.Name); !ok {
			return nil, fmt.Errorf("skill source %s holds no skill %s", ref.Source, ref.Name)
		}
		if _, taken := selected.byName[ref.Name]; taken {
			return nil, fmt.Errorf("skill %s is named twice", ref.Name)
		}
		selected.byName[ref.Name] = source
		selected.order = append(selected.order, ref.Name)
	}
	return selected, nil
}

// selectedSkills offers the skills a definition named, each held by the source
// that names it.
type selectedSkills struct {
	order  []string
	byName map[string]SkillSource
}

func (s selectedSkills) All() []Skill {
	skills := make([]Skill, 0, len(s.order))
	for _, name := range s.order {
		if skill, ok := s.byName[name].Get(name); ok {
			skills = append(skills, skill)
		}
	}
	return skills
}

func (s selectedSkills) Get(name string) (Skill, bool) {
	source, ok := s.byName[name]
	if !ok {
		return Skill{}, false
	}
	return source.Get(name)
}

// SelectTasks turns the tasks a definition names into the source that offers
// exactly those, in the order they are named, each started and reached by the
// source that holds it. It refuses what it cannot resolve, for the same
// reasons SelectTools does: a definition that silently offered fewer tasks than
// it asked for would have the model plan around tasks that do not exist, one
// name must mean one task, and a kind the source does not hold has no way to
// be started.
func SelectTasks(bindings []common.TaskBinding, sources map[string]TaskSource) (TaskSource, error) {
	selected := &selectedTasks{order: []string{}, byName: map[string]TaskSource{}}
	for _, ref := range bindings {
		source, ok := sources[ref.Source]
		if !ok {
			return nil, fmt.Errorf("no task source %s is held by this process", ref.Source)
		}
		if _, ok := source.Get(ref.Name); !ok {
			return nil, fmt.Errorf("task source %s holds no task %s", ref.Source, ref.Name)
		}
		if _, taken := selected.byName[ref.Name]; taken {
			return nil, fmt.Errorf("task %s is named twice", ref.Name)
		}
		selected.byName[ref.Name] = source
		selected.order = append(selected.order, ref.Name)
	}
	return selected, nil
}

// selectedTasks offers the tasks a definition named, each held by the source
// that names it. It is itself a TaskSource, so the selected set is handed to
// WithTasks as it is. It holds no per-task state: a cancel or an answer is
// routed by the task's kind name, which the log holds.
type selectedTasks struct {
	order  []string
	byName map[string]TaskSource
}

// SourceForTaskName returns the source that holds one selected task kind.
func (s *selectedTasks) SourceForTaskName(name string) (TaskSource, bool) {
	src, ok := s.byName[name]
	return src, ok
}

func (s *selectedTasks) All() []common.TaskMetadata {
	tasks := make([]common.TaskMetadata, 0, len(s.order))
	for _, name := range s.order {
		if meta, ok := s.byName[name].Get(name); ok {
			tasks = append(tasks, meta)
		}
	}
	return tasks
}

func (s *selectedTasks) Get(name string) (common.TaskMetadata, bool) {
	source, ok := s.byName[name]
	if !ok {
		return common.TaskMetadata{}, false
	}
	return source.Get(name)
}

// Start launches one kind on the source that holds it.
func (s *selectedTasks) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	source, ok := s.byName[name]
	if !ok {
		return nil, fmt.Errorf("task not selected: %s", name)
	}
	return source.Start(ctx, name, ref, args)
}

func (s *selectedTasks) Cancel(ctx context.Context, addr common.TaskAddress, reason string) error {
	source, err := s.sourceFor()
	if err != nil {
		return err
	}
	return source.Cancel(ctx, addr, reason)
}

func (s *selectedTasks) ProvideInput(ctx context.Context, addr common.TaskAddress, requestID, input string) error {
	source, err := s.sourceFor()
	if err != nil {
		return err
	}
	return source.ProvideInput(ctx, addr, requestID, input)
}

// sourceFor is the fallback for a call that arrived without its kind: with
// one selected source that source is the only candidate.
func (s *selectedTasks) sourceFor() (TaskSource, error) {
	if len(s.byName) == 1 {
		for _, source := range s.byName {
			return source, nil
		}
	}
	return nil, fmt.Errorf("the address carries no task kind, so the source cannot be told apart")
}
