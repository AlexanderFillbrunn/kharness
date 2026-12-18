package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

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
	path    string
	tools   agent.ToolResolver
	skills  agent.SkillResolver
	tasks   agent.TaskResolver
	models  agent.ModelResolver
	catalog ModelLookup
	secrets common.SecretStore
	options []agent.AgentOption

	mu      sync.Mutex
	modTime time.Time
	spec    *agent.AgentSpec

	taskController common.TaskController
}

// NewFileResolver reads an agent definition from the file at path, building
// its agent from the tool sources, the skill sets, the task sources, the
// model resolver, the model catalog, the secret store and the options given,
// which are the parts a file cannot supply.

func NewFileResolver(path string, tools agent.ToolResolver, skills agent.SkillResolver, tasks agent.TaskResolver, models agent.ModelResolver, modelCatalog ModelLookup, secrets common.SecretStore, options ...agent.AgentOption) *FileResolver {
	return &FileResolver{path: path, tools: tools, skills: skills, tasks: tasks, models: models, catalog: modelCatalog, secrets: secrets, options: options}
}

// WithTaskController pairs the resolved task set with this controller, as the
// WithTasks(set, controller) pair — for hosts whose tasks are the resolver's
// own (devchat) instead of a source composite.
func (f *FileResolver) WithTaskController(c common.TaskController) *FileResolver {
	f.taskController = c
	return f
}

// ResolveAgent returns the agent the settings file describes, reading it
// again only if it changed since the last read.
func (f *FileResolver) ResolveAgent(ctx context.Context, _ string) (agent.AgentSpec, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	info, err := os.Stat(f.path)
	if err != nil {
		return agent.AgentSpec{}, fmt.Errorf("read agent definition %s: %w", f.path, err)
	}
	if f.spec != nil && !info.ModTime().After(f.modTime) {
		return *f.spec, nil
	}

	def, err := f.loadDefinition()
	if err != nil {
		return agent.AgentSpec{}, err
	}

	spec, err := buildSpec(ctx, def, f.tools, f.skills, f.tasks, f.catalog, f.secrets, f.taskController, f.options...)
	if err != nil {
		return agent.AgentSpec{}, fmt.Errorf("the agent in %s does not build: %w", f.path, err)
	}
	spec.Revision = info.ModTime()
	f.modTime = info.ModTime()
	f.spec = &spec
	return spec, nil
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
func buildSpec(ctx context.Context, def AgentDefinition, tools agent.ToolResolver, skills agent.SkillResolver, tasks agent.TaskResolver, modelCatalog ModelLookup, secrets common.SecretStore, taskController common.TaskController, options ...agent.AgentOption) (agent.AgentSpec, error) {
	if def.Model == "" {
		return agent.AgentSpec{}, errors.New("the definition names no model to ask")
	}
	selectedTools, err := SelectTools(ctx, def.Tools, tools)
	if err != nil {
		return agent.AgentSpec{}, err
	}
	opts := append(slices.Clone(options), agent.WithTools(selectedTools))
	if len(def.Skills) > 0 {
		selectedSkills, err := SelectSkills(ctx, def.Skills, skills)
		if err != nil {
			return agent.AgentSpec{}, err
		}
		opts = append(slices.Clone(opts), agent.WithSkills(selectedSkills))
	}
	if len(def.Tasks) > 0 {
		selectedTasks, err := SelectTasks(ctx, def.Tasks, tasks)
		if err != nil {
			return agent.AgentSpec{}, err
		}
		opts = append(slices.Clone(opts), agent.WithTasks(selectedTasks, taskController))
	}
	if len(def.Interrupts) > 0 {
		opts = append(slices.Clone(opts), agent.WithInterrupts(def.Interrupts))
	}
	config := enrichConfig(def, LookupModel(modelCatalog, def.Model))

	// The model is not resolved here: the worker resolves one per run, with
	// the run's actor and session (ResolveModel). The compactor the method
	// names is not built here either: the agent only checks budgets and
	// writes records, and ResolveCompaction equips the worker. The worker
	// builds the agent from the returned spec and caches it.
	return agent.AgentSpec{Config: config, Options: opts}, nil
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

// SelectTools resolves the tools a definition names through the loader, in
// binding order. A binding naming a source or tool the loader does not know
// is refused rather than skipped: a definition that silently offered fewer
// tools than it asked for would have the model plan around tools that do not
// exist. The same goes for a tool named twice, since the model picks by name
// and the agent routes by name, so one name must mean one tool. A deferred
// binding marks the tool on a copy, leaving the source's own tool untouched.
func SelectTools(ctx context.Context, bindings []ToolBinding, resolver agent.ToolResolver) (agent.ToolSet, error) {
	var out []*agent.Tool
	seen := map[string]bool{}
	for _, ref := range bindings {
		tool, err := resolver.Resolve(ctx, ref.Source, ref.Name)
		if err != nil {
			return nil, err
		}
		name := tool.Name
		if seen[name] {
			return nil, fmt.Errorf("tool %s is named twice", name)
		}
		seen[name] = true
		if ref.Deferred {
			cp := *tool
			cp.Deferred = true
			tool = &cp
		}
		out = append(out, tool)
	}
	return agent.NewToolSet(out), nil
}

// SelectSkills resolves the skills a definition names through the loader. An
// empty binding name takes every skill of its source (AllFrom). Unknown
// sources, unknown skills and duplicate names are refused, for the same
// reasons SelectTools refuses them.
func SelectSkills(ctx context.Context, bindings []SkillBinding, resolver agent.SkillResolver) (agent.SkillSet, error) {
	var out []*agent.Skill
	seen := map[string]bool{}
	for _, ref := range bindings {
		var skills []*agent.Skill
		if ref.Name == "" {
			var err error
			skills, err = resolver.ResolveFrom(ctx, ref.Source)
			if err != nil {
				return nil, err
			}
			if skills == nil {
				return nil, fmt.Errorf("no skill source %s is held by this process", ref.Source)
			}
		} else {
			skill, err := resolver.Resolve(ctx, ref.Source, ref.Name)
			if err != nil {
				return nil, err
			}
			skills = []*agent.Skill{skill}
		}
		for _, skill := range skills {
			if seen[skill.Name] {
				return nil, fmt.Errorf("skill %s is named twice", skill.Name)
			}
			seen[skill.Name] = true
			out = append(out, skill)
		}
	}
	return agent.NewSkillSet(out), nil
}

// SelectTasks resolves the task kinds a definition names through the loader,
// with the same refusal rules as SelectTools.
func SelectTasks(ctx context.Context, bindings []TaskBinding, resolver agent.TaskResolver) (common.TaskSet, error) {
	var out []common.Task
	seen := map[string]bool{}
	for _, ref := range bindings {
		meta, err := resolver.Resolve(ctx, ref.Source, ref.Name)
		if err != nil {
			return nil, err
		}
		if seen[meta.Name] {
			return nil, fmt.Errorf("task %s is named twice", meta.Name)
		}
		seen[meta.Name] = true
		out = append(out, *meta)
	}
	return common.NewTaskSet(out), nil
}
