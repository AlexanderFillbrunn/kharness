package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// FileResolver builds an agent from a settings file. It ignores the agent id:
// every id names the one agent the file describes, which is what local
// testing wants and nothing a deployed resolver would promise.
//
// The file is read again when it changes, and not before: the mod time is
// what the resolver remembers, so editing the prompt, the model or the tools
// between one arc and the next takes effect on the next arc without anything
// watching the file.
type FileResolver struct {
	path        string
	toolSources map[string]agent.ToolProvider
	skillSets   map[string]agent.SkillSet
	taskSources map[string]agent.TaskSource
	models      agent.ModelResolver
	catalog     ModelLookup
	secrets     common.SecretStore
	options     []agent.AgentOption

	mu      sync.Mutex
	modTime time.Time
	agent   *agent.AgentLoop
}

// NewFileResolver reads an agent definition from the file at path, building
// its agent from the tool sources, the skill sets, the task sources, the
// model resolver, the model catalog, the secret store and the options given,
// which are the parts a file cannot supply.
func NewFileResolver(path string, toolSources map[string]agent.ToolProvider, skillSets map[string]agent.SkillSet, taskSources map[string]agent.TaskSource, models agent.ModelResolver, modelCatalog ModelLookup, secrets common.SecretStore, options ...agent.AgentOption) *FileResolver {
	return &FileResolver{path: path, toolSources: toolSources, skillSets: skillSets, taskSources: taskSources, models: models, catalog: modelCatalog, secrets: secrets, options: options}
}

// ResolveAgent returns the agent the settings file describes, reading it
// again only if it changed since the last read.
func (f *FileResolver) ResolveAgent(ctx context.Context, _ string) (*agent.AgentLoop, error) {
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

	agentLoop, err := buildAgent(ctx, def, f.toolSources, f.skillSets, f.taskSources, f.models, f.catalog, f.secrets, f.options...)
	if err != nil {
		return nil, fmt.Errorf("the agent in %s does not build: %w", f.path, err)
	}
	f.modTime = info.ModTime()
	f.agent = agentLoop
	return agentLoop, nil
}

// loadDefinition reads and parses the settings file. The caller holds f.mu.
func (f *FileResolver) loadDefinition() (AgentDefinition, error) {
	raw, err := os.ReadFile(f.path)
	if err != nil {
		return AgentDefinition{}, fmt.Errorf("read agent definition %s: %w", f.path, err)
	}
	var def AgentDefinition
	if err := json.Unmarshal(raw, &def); err != nil {
		return AgentDefinition{}, fmt.Errorf("parse agent definition %s: %w", f.path, err)
	}
	return def, nil
}

// ResolveCompaction equips a compaction under any agent this resolver
// describes: the compactor the definition's method names plus the stamp for
// the COMPACTED record. It reads the same file as ResolveAgent and never
// builds the agent, so a process that only compacts pays for neither its
// tools nor its prompt — only a compactor's model client, when the method is
// "llm".
func (f *FileResolver) ResolveCompaction(ctx context.Context, _ string, sessionMedia common.MediaStore) (*agent.Compaction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	def, err := f.loadDefinition()
	if err != nil {
		return nil, err
	}
	modelRef := def.Compaction.Model
	if modelRef == "" {
		modelRef = def.Model
	}
	return NewCompactor(ctx, def.Compaction, modelRef, ModelSource{Models: f.models, Catalog: f.catalog, Secrets: f.secrets}, sessionMedia)
}

// buildAgent turns a definition into the agent that runs it, using the
// sources the process holds. Shared by FileResolver and CatalogResolver.
func buildAgent(ctx context.Context, def AgentDefinition, toolSources map[string]agent.ToolProvider, skillSets map[string]agent.SkillSet, taskSources map[string]agent.TaskSource, models agent.ModelResolver, modelCatalog ModelLookup, secrets common.SecretStore, options ...agent.AgentOption) (*agent.AgentLoop, error) {
	if def.Model == "" {
		return nil, errors.New("the definition names no model to ask")
	}
	tools, err := SelectTools(def.Tools, toolSources)
	if err != nil {
		return nil, err
	}
	opts := options
	if len(def.Skills) > 0 {
		skillSet, err := SelectSkills(def.Skills, skillSets)
		if err != nil {
			return nil, err
		}
		opts = append(slices.Clone(opts), agent.WithSkills(skillSet))
	}
	if len(def.Tasks) > 0 {
		tasks, err := SelectTasks(def.Tasks, taskSources)
		if err != nil {
			return nil, err
		}
		opts = append(slices.Clone(opts), agent.WithTasks(tasks))
	}
	if len(def.Interrupts) > 0 {
		opts = append(slices.Clone(opts), agent.WithInterrupts(def.Interrupts))
	}
	config := enrichConfig(def, LookupModel(modelCatalog, def.Model))

	// The model is not resolved here: the worker resolves one per run, with
	// the run's actor and session (ResolveModel). The compactor the method
	// names is not built here either: the agent only checks budgets and
	// writes records, and ResolveCompaction equips the worker.
	return agent.NewAgentLoop(config, tools, opts...)
}

// enrichConfig resolves a definition into the enriched AgentConfig handed to
// agent.NewAgentLoop: the model's catalog facts and the compaction budgets
// defaulted from its context window. It builds no clients and no agent.
func enrichConfig(def AgentDefinition, model agent.Model) *agent.AgentConfig {
	config := &agent.AgentConfig{SystemPrompt: def.SystemPrompt, Model: model}
	compaction := def.Compaction
	if compaction.Method != "" {
		// The method names which compactor the worker resolves, not the
		// agent: the agent's config only records that compaction is on.
		config.Compaction = agent.CompactionConfig{
			Enabled:     true,
			LowerBudget: orDefault(compaction.LowerBudget, model.ContextWindow*3/4),
			TranscriptLimits: agent.TranscriptLimits{
				KeepRecentTokens:   orDefault(compaction.KeepRecentTokens, agent.DefaultKeepRecentTokens),
				MaxToolResultChars: orDefault(compaction.MaxToolResultChars, agent.DefaultMaxToolResultChars),
				ArcThresholdTokens: orDefault(compaction.ArcThresholdTokens, agent.DefaultArcThresholdTokens),
			},
		}
		// The higher budget sits just below the context window, leaving a
		// reserve for one more tool result.
		config.Compaction.HigherBudget = orDefault(compaction.HigherBudget, model.ContextWindow-agent.ContextWindowReserve)
	}
	return config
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
func SelectTools(bindings []ToolBinding, sources map[string]agent.ToolProvider) (agent.ToolProvider, error) {
	selected := selectedTools{order: []string{}, byName: map[string]agent.ToolProvider{}, deferred: map[string]bool{}}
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
		selected.deferred[ref.Name] = ref.Deferred
	}
	return selected, nil
}

// selectedTools offers the tools a definition named, each answered by the
// source that holds it.
type selectedTools struct {
	order    []string
	byName   map[string]agent.ToolProvider
	deferred map[string]bool
}

func (s selectedTools) All() []*mcp.Tool {
	tools := make([]*mcp.Tool, 0, len(s.order))
	for _, name := range s.order {
		if tool, ok := s.byName[name].Get(name); ok {
			if s.deferred[name] {
				// The marker rides on a copy: the source's tool is shared by
				// every agent that binds it, and must not be mutated here.
				tool = agent.MarkDeferredTool(tool, agent.DeferredMetaBinding)
			}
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
func (s selectedTools) Invoke(ctx context.Context, name string, args any) (agent.ToolOutcome, error) {
	source, ok := s.byName[name]
	if !ok {
		return agent.ToolOutcome{}, fmt.Errorf("tool not selected: %s", name)
	}
	return source.Invoke(ctx, name, args)
}

// SelectSkills turns the skills a definition names into the set that offers
// exactly those: the referenced sets are combined under their prefix, and the
// bindings filter the combination to the named skills — an empty name binds
// every skill of its set. It refuses what it cannot resolve, for the same
// reasons SelectTools does: a definition that names a skill nothing holds
// would have the model plan around a skill that does not exist, and one name
// must mean one skill.
func SelectSkills(bindings []SkillBinding, sets map[string]agent.SkillSet) (agent.SkillSet, error) {
	combined := prefixSkillSet{sets: map[string]agent.SkillSet{}}
	for _, ref := range bindings {
		set, ok := sets[ref.Source]
		if !ok {
			return nil, fmt.Errorf("no skill set %s is held by this process", ref.Source)
		}
		combined.sets[ref.Source] = set
	}
	selected := selectedSkillSet{set: combined}
	for _, ref := range bindings {
		names := []string{ref.Source + "/" + ref.Name}
		if ref.Name == "" {
			names = nil
			for _, s := range combined.sets[ref.Source].All() {
				names = append(names, ref.Source+"/"+s.Name)
			}
		}
		for _, name := range names {
			if _, ok := combined.Get(name); !ok {
				return nil, fmt.Errorf("skill set %s holds no skill %s", ref.Source, name)
			}
			if slices.Contains(selected.order, name) {
				return nil, fmt.Errorf("skill %s is named twice", name)
			}
			selected.order = append(selected.order, name)
		}
	}
	return selected, nil
}

// selectedSkillSet filters a combined set to the skills the bindings named, in
// the order they were named. The combining itself is the set it wraps.
type selectedSkillSet struct {
	set   agent.SkillSet
	order []string
}

func (s selectedSkillSet) All() []agent.Skill {
	skills := make([]agent.Skill, 0, len(s.order))
	for _, name := range s.order {
		if skill, ok := s.set.Get(name); ok {
			skills = append(skills, skill)
		}
	}
	return skills
}

func (s selectedSkillSet) Get(name string) (agent.Skill, bool) {
	if !slices.Contains(s.order, name) {
		return agent.Skill{}, false
	}
	return s.set.Get(name)
}

// prefixSkillSet combines several skill sets into one. The sets map is keyed
// by prefix — a skill is offered as "<prefix>/<name>" — so Get splits the name
// and resolves through the map, and All returns every skill of every set,
// sorted by name.
type prefixSkillSet struct {
	sets map[string]agent.SkillSet
}

func (s prefixSkillSet) All() []agent.Skill {
	var all []agent.Skill
	for prefix, set := range s.sets {
		for _, skill := range set.All() {
			skill.Name = prefix + "/" + skill.Name
			all = append(all, skill)
		}
	}
	slices.SortFunc(all, func(a, b agent.Skill) int { return strings.Compare(a.Name, b.Name) })
	return all
}

func (s prefixSkillSet) Get(name string) (agent.Skill, bool) {
	prefix, rest, ok := strings.Cut(name, "/")
	if !ok {
		return agent.Skill{}, false
	}
	set, ok := s.sets[prefix]
	if !ok {
		return agent.Skill{}, false
	}
	skill, ok := set.Get(rest)
	if !ok {
		return agent.Skill{}, false
	}
	skill.Name = name
	return skill, true
}

// SelectTasks turns the tasks a definition names into the source that offers
// exactly those, in the order they are named, each started and reached by the
// source that holds it. It refuses what it cannot resolve, for the same
// reasons SelectTools does: a definition that silently offered fewer tasks than
// it asked for would have the model plan around tasks that do not exist, one
// name must mean one task, and a kind the source does not hold has no way to
// be started.
func SelectTasks(bindings []TaskBinding, sources map[string]agent.TaskSource) (agent.TaskSource, error) {
	selected := &selectedTasks{order: []string{}, byName: map[string]agent.TaskSource{}}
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
// agent.WithTasks as it is. It holds no per-task state: a cancel or an answer
// is routed by the task's kind name, which the log holds.
type selectedTasks struct {
	order  []string
	byName map[string]agent.TaskSource
}

// SourceForTaskName returns the source that holds one selected task kind.
func (s *selectedTasks) SourceForTaskName(name string) (agent.TaskSource, bool) {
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
func (s *selectedTasks) sourceFor() (agent.TaskSource, error) {
	if len(s.byName) == 1 {
		for _, source := range s.byName {
			return source, nil
		}
	}
	return nil, fmt.Errorf("the address carries no task kind, so the source cannot be told apart")
}
