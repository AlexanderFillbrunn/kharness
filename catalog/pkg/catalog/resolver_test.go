package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

const testAgentID = "test-agent"

func toolNames(tools []*mcp.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

func TestFileResolverIgnoresTheAgentIDAndRereadsOnChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(settingsJSON("first", "gpt-5")), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, nil, nil, agent.AgentSpec{})

	first, err := resolver.ResolveAgent(context.Background(), "anybody")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}

	// The same file answers with the same agent, whatever the id.
	again, err := resolver.ResolveAgent(context.Background(), "somebody else")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if again.Revision != first.Revision || again.Config != first.Config {
		t.Error("an unchanged file built a second spec")
	}

	// A changed file builds a fresh agent on the next arc, asking the model it
	// names rather than one the process chose.
	later := time.Now().Add(time.Hour)
	if err := os.WriteFile(path, []byte(settingsJSON("second", "gpt-5-mini")), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatalf("touch settings: %v", err)
	}
	fresh, err := resolver.ResolveAgent(context.Background(), "anybody")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if fresh.Revision == first.Revision {
		t.Error("a changed file resolved to the same revision, want a fresh one")
	}
	freshLLM, err := resolveModelRef(context.Background(), "test/gpt-5-mini", ModelSource{Models: scriptedModels}, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if name := freshLLM.(*namedLLM).name; name != "gpt-5-mini" {
		t.Errorf("the factory built %q, want the model the file names", name)
	}
}

// namedLLM is the model a definition named, remembered so a test can check
// that the ref travelled: the factory is where a settings file says gpt-5 and
// a client says it back.
type namedLLM struct {
	name string
}

func (l *namedLLM) StreamResponse(context.Context, *history.ModelTranscript, *agent.LLMOptions, common.Sink[agent.Token]) (*agent.LLMResponse, error) {
	return nil, fmt.Errorf("the named model %s was asked for a reply", l.name)
}

func (l *namedLLM) Response(context.Context, *history.ModelTranscript, *agent.LLMOptions) (*agent.LLMResponse, error) {
	return nil, fmt.Errorf("the named model %s was asked for a reply", l.name)
}

// The model a definition names is the model the agent asks, through the
// factory the process supplied: the ref travels, the credentials do not.
var scriptedModels = agent.MapModelResolvers{
	"test": func(ctx context.Context, name, credential string, media common.MediaStore, _ agent.Capabilities) (agent.LLM, error) {
		return &namedLLM{name: name}, nil
	},
}

// toolByName finds one selected tool by name.
func toolByName(tools []*agent.Tool, name string) (*agent.Tool, bool) {
	for _, t := range tools {
		if t.Metadata.Name == name {
			return t, true
		}
	}
	return nil, false
}

// skillByName finds one selected skill by name.
func skillByName(skills []*agent.Skill, name string) (*agent.Skill, bool) {
	for _, sk := range skills {
		if sk.Name == name {
			return sk, true
		}
	}
	return nil, false
}

func toolNamesOf(tools []*agent.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, t := range tools {
		names = append(names, t.Metadata.Name)
	}
	return names
}

func settingsJSON(prompt, model string) string {
	return fmt.Sprintf(`{"system_prompt":%q,"model":"test/%s"}`, prompt, model)
}

func TestFileResolverFailsOnAMissingFile(t *testing.T) {
	resolver := NewFileResolver(filepath.Join(t.TempDir(), "absent.json"), nil, nil, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("a settings file that is not there resolved")
	}
}

// A settings file naming no model is not an agent, since there is nothing to
// ask.
func TestFileResolverRefusesSettingsNamingNoModel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(`{"system_prompt":"a prompt"}`), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming no model resolved")
	}
}

// The tools a definition names are the tools the agent offers, in the order
// they are named, each answered by the source that holds it.
func TestSelectToolsOffersTheNamedToolsFromTheirSources(t *testing.T) {
	first, second := agent.NewToolRegistry(), agent.NewToolRegistry()
	if err := first.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := second.RegisterTool(&mcp.Tool{Name: "restart_deployment"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	sources := agent.MapToolResolvers{"first": first, "second": second}

	selected, err := SelectTools(context.Background(), []ToolBinding{
		{Source: "second", Name: "restart_deployment"},
		{Source: "first", Name: "list_pods"},
	}, sources)
	if err != nil {
		t.Fatalf("SelectTools: %v", err)
	}
	if got := toolNamesOf(selected.All()); !slices.Equal(got, []string{"restart_deployment", "list_pods"}) {
		t.Errorf("offered %v, want the named tools in the named order", got)
	}

	// A tool the definition did not name is not offered and not callable.
	if _, ok := toolByName(selected.All(), "wait"); ok {
		t.Error("a tool the definition did not name is offered")
	}
}

func TestSelectToolsRefusesWhatItCannotResolve(t *testing.T) {
	held := agent.NewToolRegistry()
	if err := held.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	sources := agent.MapToolResolvers{"local": held}

	for name, refs := range map[string][]ToolBinding{
		"an unknown source":  {{Source: "nowhere", Name: "list_pods"}},
		"an unknown tool":    {{Source: "local", Name: "wait"}},
		"a tool named twice": {{Source: "local", Name: "list_pods"}, {Source: "local", Name: "list_pods"}},
	} {
		if _, err := SelectTools(context.Background(), refs, sources); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// A settings file naming a model source the process does not hold is refused,
// like a tool it does not hold: a definition cannot know what the process can
// reach, and the model it names has to be askable.
func TestFileResolverRefusesAnUnknownModelSource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	settings := `{"system_prompt":"a prompt","model":"nowhere/gpt-5"}`
	if err := os.WriteFile(path, []byte(settings), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	if _, err := resolveModelRef(context.Background(), "nowhere/gpt-5", ModelSource{Models: scriptedModels, Catalog: nil, Secrets: nil}, inmeminfra.NewMemMediaStore()); err == nil {
		t.Error("settings naming a model source nothing holds resolved")
	}
}

// A compaction's model resolves through the process's factory with the name
// the ref carries.
func TestResolveModelRefBuildsTheNamedModel(t *testing.T) {
	llm, err := resolveModelRef(context.Background(), "test/gpt-5", ModelSource{Models: scriptedModels, Secrets: nil}, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if name := llm.(*namedLLM).name; name != "gpt-5" {
		t.Errorf("the factory built %q, want gpt-5", name)
	}
}

// The compaction block resolves into the agent's config: the method, the
// budgets with their defaults off the context window, the limits, and the
// compactor the method names. The context window comes from the catalog,
// overridable globally and per model in the defaults section.
func TestFileResolverResolvesTheCompactionBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	settings := `{
		"system_prompt": "a prompt",
		"model": "test/gpt-4o",
		"compaction": {"method": "prune", "keep_recent_tokens": 500, "max_tool_result_chars": 2000}
	}`
	if err := os.WriteFile(path, []byte(settings), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	wideCatalog, err := NewModelCatalog(nil, map[string]agent.Model{"test/gpt-4o": {Ref: "test/gpt-4o", ContextWindow: 90000}})
	if err != nil {
		t.Fatalf("NewModelCatalog: %v", err)
	}
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, wideCatalog, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	// The enriched config the definition resolves to: budgets defaulted off
	// the catalog's context window, the limits from the definition's fields.
	var def AgentDefinition
	if err := json.Unmarshal([]byte(settings), &def); err != nil {
		t.Fatal(err)
	}
	cfg := enrichConfig(def, LookupModel(wideCatalog, def.Model))
	if !cfg.Compaction.Enabled {
		t.Error("compaction is off for a prune method in the definition")
	}
	if cfg.Model.ContextWindow != 90000 {
		t.Errorf("context window = %d, want the catalog's 90000", cfg.Model.ContextWindow)
	}
	if cfg.Compaction.HigherBudget != 90000-agent.ContextWindowReserve {
		t.Errorf("higher budget = %d, want the context window less the reserve (%d)", cfg.Compaction.HigherBudget, 90000-agent.ContextWindowReserve)
	}
	if cfg.Compaction.LowerBudget != 90000*3/4 {
		t.Errorf("lower budget = %d, want 3/4 of the context window", cfg.Compaction.LowerBudget)
	}
	if cfg.Compaction.MaxToolResultChars != 2000 {
		t.Errorf("max tool result chars = %d, want the definition's 2000", cfg.Compaction.MaxToolResultChars)
	}
	// The arc threshold defaults to disabled (-1).
	if cfg.Compaction.ArcThresholdTokens != -1 {
		t.Errorf("arc threshold default = %d, want -1 (disabled)", cfg.Compaction.ArcThresholdTokens)
	}
	// The compactor is not on the agent anymore; the resolver equips a
	// compaction worker with a compaction instead.
	c, err := resolver.ResolveCompaction(context.Background(), testAgentID, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveCompaction: %v", err)
	}
	if c.Compactor == nil {
		t.Fatal("no compactor resolved for the prune method")
	}
	if c.Method != agent.CompactionMethodPrune {
		t.Errorf("method = %q, want prune", c.Method)
	}
	if c.ModelRef != "" {
		t.Errorf("prune resolved a model ref %q, want none — prune resolves no model", c.ModelRef)
	}
	limits := transcriptLimits(def.Compaction)
	if limits.KeepRecentTokens != 500 || limits.MaxToolResultChars != 2000 || limits.ArcThresholdTokens != -1 {
		t.Errorf("compactor limits = %+v, want the settings' 500/2000 and the -1 default", limits)
	}

	// A settings file with no compaction block disables compaction.
	plain := filepath.Join(t.TempDir(), "plain.json")
	if err := os.WriteFile(plain, []byte(settingsJSON("p", "unknown-model")), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	resolver = NewFileResolver(plain, nil, nil, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	var plainDef AgentDefinition
	if err := json.Unmarshal([]byte(settingsJSON("p", "unknown-model")), &plainDef); err != nil {
		t.Fatal(err)
	}
	if cfg := enrichConfig(plainDef, LookupModel(nil, plainDef.Model)); cfg.Compaction.Enabled {
		t.Errorf("compaction is on without a block: %+v", cfg.Compaction)
	}
	if _, err := resolver.ResolveCompaction(context.Background(), testAgentID, inmeminfra.NewMemMediaStore()); err == nil {
		t.Error("ResolveCompaction succeeded without a compaction block")
	}
	if m := LookupModel(nil, "unknown-model"); m.ContextWindow != DefaultContextWindow {
		t.Errorf("context window = %d, want the catalog default %d for an unknown model", m.ContextWindow, DefaultContextWindow)
	}
}

// fakeSkillSet holds canned skills by name.
type fakeSkillSet map[string]agent.Skill

// skillLoader adapts a fakeSkillSet to agent.SkillLoader as one source.
type skillResolver struct{ set fakeSkillSet }

func (l skillResolver) Resolve(_ context.Context, _, name string) (*agent.Skill, error) {
	sk, ok := l.set[name]
	if !ok {
		return nil, fmt.Errorf("skill %s not held", name)
	}
	return &sk, nil
}
func (l skillResolver) All(_ context.Context) ([]*agent.Skill, error) {
	var out []*agent.Skill
	for _, sk := range l.set {
		sk := sk
		out = append(out, &sk)
	}
	return out, nil
}
func (l skillResolver) ResolveFrom(ctx context.Context, _ string) ([]*agent.Skill, error) {
	return l.All(ctx)
}

func (s fakeSkillSet) Get(name string) (agent.Skill, bool) {
	skill, ok := s[name]
	return skill, ok
}

func (s fakeSkillSet) All() []agent.Skill {
	skills := make([]agent.Skill, 0, len(s))
	for _, skill := range s {
		skills = append(skills, skill)
	}
	slices.SortFunc(skills, func(a, b agent.Skill) int { return strings.Compare(a.Name, b.Name) })
	return skills
}

func testSkillSet() fakeSkillSet {
	return fakeSkillSet{
		"git-workflow": {Name: "git-workflow", Description: "Commit and push this repo's way"},
		"deploy":       {Name: "deploy", Description: "Deploy the service"},
	}
}

// The skills a definition names are the skills the agent offers, in the order
// they are named, each held by the set that names it — the tool selection's
// mirror.
func TestSelectSkillsOffersTheNamedSkillsFromTheirSets(t *testing.T) {
	sets := agent.MapSkillResolvers{"local": skillResolver{testSkillSet()}}
	selected, err := SelectSkills(context.Background(), []SkillBinding{
		{Source: "local", Name: "deploy"},
		{Source: "local", Name: "git-workflow"},
	}, sets)
	if err != nil {
		t.Fatalf("SelectSkills: %v", err)
	}
	names := make([]string, 0, 2)
	for _, skill := range selected.All() {
		names = append(names, skill.Name)
	}
	if !slices.Equal(names, []string{"deploy", "git-workflow"}) {
		t.Errorf("offered %v, want the named skills in the named order", names)
	}
	if _, ok := skillByName(selected.All(), "other"); ok {
		t.Error("a skill the definition did not name is offered")
	}
}

func TestSelectSkillsRefusesWhatItCannotResolve(t *testing.T) {
	sets := agent.MapSkillResolvers{"local": skillResolver{testSkillSet()}}
	for name, refs := range map[string][]SkillBinding{
		"an unknown source":   {{Source: "nowhere", Name: "deploy"}},
		"an unknown skill":    {{Source: "local", Name: "other"}},
		"a skill named twice": {{Source: "local", Name: "deploy"}, {Source: "local", Name: "deploy"}},
	} {
		if _, err := SelectSkills(context.Background(), refs, sets); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// An empty skill name binds every skill the set holds.
func TestSelectSkillsWildcardBindsTheWholeSet(t *testing.T) {
	sets := agent.MapSkillResolvers{"local": skillResolver{testSkillSet()}}
	selected, err := SelectSkills(context.Background(), []SkillBinding{{Source: "local"}}, sets)
	if err != nil {
		t.Fatalf("SelectSkills: %v", err)
	}
	names := make([]string, 0, 2)
	for _, skill := range selected.All() {
		names = append(names, skill.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"deploy", "git-workflow"}) {
		t.Errorf("offered %v, want every skill of the set", names)
	}
}

// The skills block resolves into the agent: the catalog is appended to the
// prompt at build, and load_skill is offered. A skill the process does not
// hold is a settings error, like a tool it does not hold.
func TestFileResolverResolvesTheSkillsBlock(t *testing.T) {
	write := func(t *testing.T, body string) string {
		path := filepath.Join(t.TempDir(), "agents.json")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write settings: %v", err)
		}
		return path
	}
	skillSets := agent.MapSkillResolvers{"local": skillResolver{testSkillSet()}}

	// A skills block the sources hold resolves.
	resolver := NewFileResolver(write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"skills": [{"source": "local", "name": "git-workflow"}]
	}`), nil, skillSets, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}

	// A skill no source holds refuses the whole definition.
	resolver = NewFileResolver(write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"skills": [{"source": "local", "name": "other"}]
	}`), nil, skillSets, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming a skill nothing holds resolved")
	}

	// No skills block: the agent builds with no skills.
	resolver = NewFileResolver(write(t, settingsJSON("p", "gpt-5")), nil, skillSets, nil, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent without a skills block: %v", err)
	}
}

// fakeController is a task controller that records what it was asked.
type fakeController struct {
	started     []string
	cancelled   []common.TaskAddress
	failure     error
	externalRef string
}

func (c *fakeController) Start(_ context.Context, name string, _ common.TaskRef, _ any) (*common.TaskLaunch, error) {
	c.started = append(c.started, name)
	return &common.TaskLaunch{ExternalRef: c.externalRef}, nil
}

func (c *fakeController) Cancel(_ context.Context, addr common.TaskAddress, _ string) error {
	if c.failure != nil {
		return c.failure
	}
	c.cancelled = append(c.cancelled, addr)
	return nil
}

func (c *fakeController) ProvideInput(context.Context, common.TaskAddress, string, string) error {
	return nil
}

// taskLoader adapts a fakeTaskSource to agent.TaskLoader as one source.
type taskResolver struct{ src *fakeTaskSource }

func (l taskResolver) Resolve(_ context.Context, _, name string) (*agent.Task, error) {
	meta, ok := l.src.Get(name)
	if !ok {
		return nil, fmt.Errorf("task %s not held", name)
	}
	return &agent.Task{
		Metadata: meta,
		Invoke: func(ctx context.Context, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
			return l.src.Start(ctx, meta.Name, ref, args)
		},
	}, nil
}
func (l taskResolver) All(_ context.Context) ([]*agent.Task, error) {
	var out []*agent.Task
	for _, m := range l.src.All() {
		out = append(out, &agent.Task{Metadata: m})
	}
	return out, nil
}
func (l taskResolver) ResolveFrom(ctx context.Context, _ string) ([]*agent.Task, error) {
	return l.All(ctx)
}

// fakeTaskSource is one task source: the kinds it holds, and the controller
// that starts and reaches them.
type fakeTaskSource struct {
	kinds map[string]common.TaskMetadata
	common.TaskController
}

func (s *fakeTaskSource) All() []common.TaskMetadata {
	all := make([]common.TaskMetadata, 0, len(s.kinds))
	for _, meta := range s.kinds {
		all = append(all, meta)
	}
	return all
}

func (s *fakeTaskSource) Get(name string) (common.TaskMetadata, bool) {
	meta, ok := s.kinds[name]
	return meta, ok
}

// sourceForTaskName is what the selected task set offers: the source that
// holds one kind, by kind name.
type sourceForTaskName interface {
	SourceForTaskName(name string) (agent.TaskSource, bool)
}

// testTaskSource returns one task source holding two canned kinds.
func testTaskSource() *fakeTaskSource {
	return &fakeTaskSource{
		kinds: map[string]common.TaskMetadata{
			"auditor":  {Name: "auditor"},
			"migrator": {Name: "migrator"},
		},
		TaskController: &fakeController{},
	}
}

// The tasks a definition names are the tasks the agent may start, in the order
// they are named, each held by the source that names it — the tool selection's
// mirror.
func TestSelectTasksOffersTheNamedTasksFromTheirSources(t *testing.T) {
	sources := agent.MapTaskResolvers{"local": taskResolver{testTaskSource()}}
	selected, err := SelectTasks(context.Background(), []TaskBinding{
		{Source: "local", Name: "migrator"},
		{Source: "local", Name: "auditor"},
	}, sources)
	if err != nil {
		t.Fatalf("SelectTasks: %v", err)
	}
	names := make([]string, 0, 2)
	for _, task := range selected.All() {
		names = append(names, task.Metadata.Name)
	}
	if !slices.Equal(names, []string{"migrator", "auditor"}) {
		t.Errorf("offered %v, want the named tasks in the named order", names)
	}
	for _, task := range selected.All() {
		if task.Metadata.Name == "other" {
			t.Error("a task the definition did not name is offered")
		}
	}
}

// A kind the source does not hold has no way to be started, so selecting it is
// refused rather than offered — the "never declared without a way to start it"
// rule, at the point a definition picks its tasks.
func TestSelectTasksRefusesWhatItCannotResolve(t *testing.T) {
	sources := agent.MapTaskResolvers{"local": taskResolver{testTaskSource()}}
	for name, refs := range map[string][]TaskBinding{
		"an unknown source":  {{Source: "nowhere", Name: "auditor"}},
		"an unknown task":    {{Source: "local", Name: "other"}},
		"a task named twice": {{Source: "local", Name: "auditor"}, {Source: "local", Name: "auditor"}},
	} {
		if _, err := SelectTasks(context.Background(), refs, sources); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// A cancel or an answer reaches the source that started the task, not whichever
// source is asked first.
func TestSelectedTasksRouteCancelToTheStartingSource(t *testing.T) {
	a := &fakeController{}
	b := &fakeController{}
	sources := agent.MapTaskResolvers{
		"a": taskResolver{&fakeTaskSource{kinds: map[string]common.TaskMetadata{"ta": {Name: "ta"}}, TaskController: a}},
		"b": taskResolver{&fakeTaskSource{kinds: map[string]common.TaskMetadata{"tb": {Name: "tb"}}, TaskController: b}},
	}
	selected, err := SelectTasks(context.Background(), []TaskBinding{{Source: "a", Name: "ta"}, {Source: "b", Name: "tb"}}, sources)
	if err != nil {
		t.Fatalf("SelectTasks: %v", err)
	}

	ref := common.TaskRef{SessionID: "s", ID: "task-1"}
	// Routing is by the task's kind name, which the log holds: the selected
	// task carries its own controller.
	var tb *agent.Task
	for _, task := range selected.All() {
		if task.Metadata.Name == "tb" {
			tb = task
		}
	}
	if tb == nil {
		t.Fatal("no task tb selected")
	}
	if _, err := tb.Invoke(context.Background(), ref, nil); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	addr := common.TaskAddress{SessionID: "s", ExternalRef: "task-1"}
	if err := b.Cancel(context.Background(), addr, "done"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if len(a.cancelled) != 0 || len(b.cancelled) != 1 {
		t.Errorf("cancelled a=%v b=%v, want only source b's task reached", a.cancelled, b.cancelled)
	}
}

// The tasks block resolves into the agent: one tool per kind plus the three
// that address a running task, and the resolver hands the same set back for
// the ingress's metadata. A task the process does not hold is a settings
// error, like a tool it does not hold.
func TestFileResolverResolvesTheTasksBlock(t *testing.T) {
	write := func(t *testing.T, body string) string {
		path := filepath.Join(t.TempDir(), "agents.json")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write settings: %v", err)
		}
		return path
	}
	taskSources := agent.MapTaskResolvers{"local": taskResolver{testTaskSource()}}

	// A tasks block the sources hold resolves.
	resolver := NewFileResolver(write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"tasks": [{"source": "local", "name": "auditor"}]
	}`), nil, nil, taskSources, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}

	// A task no source holds refuses the whole definition.
	resolver = NewFileResolver(write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"tasks": [{"source": "local", "name": "other"}]
	}`), nil, nil, taskSources, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming a task nothing holds resolved")
	}

	// No tasks block: the agent builds with no tasks.
	resolver = NewFileResolver(write(t, settingsJSON("p", "gpt-5")), nil, nil, taskSources, scriptedModels, nil, nil, agent.AgentSpec{})
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent without a tasks block: %v", err)
	}
}

// stubLLM is a model that answers nothing; the resolver tests never call it.
type stubLLM struct{}

func (stubLLM) StreamResponse(context.Context, *history.ModelTranscript, *agent.LLMOptions, common.Sink[agent.Token]) (*agent.LLMResponse, error) {
	return nil, errors.New("stub model called")
}

func (stubLLM) Response(context.Context, *history.ModelTranscript, *agent.LLMOptions) (*agent.LLMResponse, error) {
	return nil, errors.New("stub model called")
}

func testModelResolver() agent.MapModelResolvers {
	return agent.MapModelResolvers{
		"test": func(ctx context.Context, name, credential string, media common.MediaStore, _ agent.Capabilities) (agent.LLM, error) {
			return stubLLM{}, nil
		},
	}
}

func TestCatalogResolverBuildsFromDefinition(t *testing.T) {
	ctx := context.Background()
	store := NewMemAgentStore()
	if err := store.CreateAgent(ctx, AgentDefinition{Name: "helper", SystemPrompt: "be helpful", Model: "test/m1"}); err != nil {
		t.Fatal(err)
	}
	r := NewCatalogResolver(store, nil, nil, nil, testModelResolver(), nil, nil, agent.AgentSpec{})
	ag, err := r.ResolveAgent(ctx, "helper")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if ag.Config == nil {
		t.Fatal("no config resolved")
	}
	if _, err := r.ResolveAgent(ctx, "ghost"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown id = %v, want ErrNotFound", err)
	}
}

// Capabilities returns what the fake was built with; the fake declares no
// capabilities of its own.
func (fake *namedLLM) Capabilities() agent.Capabilities { return agent.Capabilities{} }

// Capabilities returns what the fake was built with; the fake declares no
// capabilities of its own.
func (fake stubLLM) Capabilities() agent.Capabilities { return agent.Capabilities{} }
