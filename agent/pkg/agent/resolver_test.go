package agent

import (
	"context"
	"errors"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// A work item that cannot say who works the arc is refused before anything is
// taken or read: there is no default agent to fall back on.
func TestWorkRefusesAnItemNamingNoAgent(t *testing.T) {
	llm := &scriptedLLM{}
	agent, err := NewAgentLoop(nil, nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	lease := inmeminfra.NewMemArcLease()
	worker, err := NewArcWorker(&logStore{}, &logStore{}, NewFixedResolver(agent), lease, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}

	if _, err := worker.Work(context.Background(), testRef(), "", 0); err == nil {
		t.Error("a work item naming no agent was accepted")
	}
	// The refusal came before the lease, so the arc is free to whoever names
	// an agent.
	if release, ok, err := lease.Acquire(context.Background(), testRef()); err != nil || !ok {
		t.Errorf("the refused item left the arc held: ok=%v err=%v", ok, err)
	} else {
		release()
	}
}

// Everything a run writes carries the agent the work item named, which is the
// whole of how the log learns who added what: the agent itself never knows.
func TestARunStampsItsEventsWithTheWorkItemsAgent(t *testing.T) {
	store := runningTaskStore(t)
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	agent, err := NewAgentLoop(nil, nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	worker, err := NewArcWorker(store, store, NewFixedResolver(agent), inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}

	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err != nil {
		t.Fatalf("Work: %v", err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.events) == 0 {
		t.Fatal("the run wrote nothing")
	}
	for _, ev := range store.events {
		if ev.AgentID != testAgentID {
			t.Errorf("event %s carries agent %q, want %q", ev.ID, ev.AgentID, testAgentID)
		}
	}
}

// The resolver is asked only once the arc is held, so a resolver that cannot
// build the agent fails a worker that owns the arc, not one queued behind
// somebody else.
type refusingResolver struct{ err error }

func (r refusingResolver) ResolveModel(context.Context, string, users.Actor, common.MediaStore) (LLM, error) {
	return nil, r.err
}

func (r refusingResolver) ResolveAgent(context.Context, string) (*AgentLoop, error) {
	return nil, r.err
}

func TestAnUnresolvableAgentFailsTheWork(t *testing.T) {
	worker, err := NewArcWorker(&logStore{}, &logStore{}, refusingResolver{err: errors.New("no such definition")}, inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(&scriptedLLM{}), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err == nil {
		t.Error("a work item naming an unresolvable agent was accepted")
	}
}

// actorRecordingResolver answers with a fixed agent and records the actor it
// was resolved under, so a test can see whose arc the worker put on the
// context.
type actorRecordingResolver struct {
	agent *AgentLoop
	got   users.Actor
}

func (r *actorRecordingResolver) ResolveAgent(ctx context.Context, _ string) (*AgentLoop, error) {
	r.got = users.ActorFrom(ctx)
	return r.agent, nil
}

// The worker derives the arc's actor from the log — a queued item's context
// carries none — and puts it on the context before resolving the agent, so
// the agent's build (MCP/A2A auth) and the run resolve per-actor credentials.
func TestWorkPutsTheArcsActorOnTheContextForTheResolver(t *testing.T) {
	store := &logStore{}
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	arc := testArcID
	if _, err := store.Persist(context.Background(), &events.Event{
		SessionID: testSessionID, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: actor},
	}); err != nil {
		t.Fatalf("persist: %v", err)
	}
	agent, err := NewAgentLoop(nil, nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	resolver := &actorRecordingResolver{agent: agent}
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	worker, err := NewArcWorker(store, store, resolver, inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err != nil {
		t.Fatalf("Work: %v", err)
	}
	if resolver.got != actor {
		t.Errorf("resolver saw actor %+v on the context, want the arc's %+v", resolver.got, actor)
	}
}

// The file resolver answers every id with the same agent, and reads the file
// again only once it changed.
func TestFileResolverIgnoresTheAgentIDAndRereadsOnChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(settingsJSON("first", "gpt-5")), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, nil, nil)

	first, err := resolver.ResolveAgent(context.Background(), "anybody")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if first.config.SystemPrompt != "first" {
		t.Errorf("prompt = %q, want the one in the file", first.config.SystemPrompt)
	}

	// The same file answers with the same agent, whatever the id.
	again, err := resolver.ResolveAgent(context.Background(), "somebody else")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if again != first {
		t.Error("an unchanged file built a second agent")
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
	if fresh == first || fresh.config.SystemPrompt != "second" {
		t.Errorf("a changed file resolved to %+v, want a fresh agent on the new prompt", fresh.config)
	}
	freshLLM, err := resolveModelRef(context.Background(), fresh.config.Model.Ref, scriptedModels, nil, nil, inmeminfra.NewMemMediaStore())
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

func (l *namedLLM) StreamResponse(context.Context, *history.ModelTranscript, *LLMOptions, common.Sink[Token]) (*LLMResponse, error) {
	return nil, fmt.Errorf("the named model %s was asked for a reply", l.name)
}

func (l *namedLLM) Response(context.Context, *history.ModelTranscript, *LLMOptions) (*LLMResponse, error) {
	return nil, fmt.Errorf("the named model %s was asked for a reply", l.name)
}

// The model a definition names is the model the agent asks, through the
// factory the process supplied: the ref travels, the credentials do not.
var scriptedModels = MapModelResolvers{
	"test": func(ctx context.Context, name, credential string, media common.MediaStore, taskRole string) (LLM, error) {
		return &namedLLM{name: name}, nil
	},
}

func settingsJSON(prompt, model string) string {
	return fmt.Sprintf(`{"system_prompt":%q,"model":"test/%s"}`, prompt, model)
}

func TestFileResolverFailsOnAMissingFile(t *testing.T) {
	resolver := NewFileResolver(filepath.Join(t.TempDir(), "absent.json"), nil, nil, nil, scriptedModels, nil, nil)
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
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, nil, nil)
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming no model resolved")
	}
}

// The tools a definition names are the tools the agent offers, in the order
// they are named, each answered by the source that holds it.
func TestSelectToolsOffersTheNamedToolsFromTheirSources(t *testing.T) {
	first, second := NewToolRegistry(), NewToolRegistry()
	if err := first.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := second.RegisterTool(&mcp.Tool{Name: "restart_deployment"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	sources := map[string]ToolProvider{"first": first, "second": second}

	selected, err := SelectTools([]common.ToolBinding{
		{Source: "second", Name: "restart_deployment"},
		{Source: "first", Name: "list_pods"},
	}, sources)
	if err != nil {
		t.Fatalf("SelectTools: %v", err)
	}
	if got := toolNames(selected.All()); !slices.Equal(got, []string{"restart_deployment", "list_pods"}) {
		t.Errorf("offered %v, want the named tools in the named order", got)
	}

	// A tool the definition did not name is not offered and not callable.
	if _, ok := selected.Get("wait"); ok {
		t.Error("a tool the definition did not name is offered")
	}
	if _, err := selected.Invoke(context.Background(), "wait", nil); err == nil {
		t.Error("a call for an unselected tool was not refused")
	}
}

func TestSelectToolsRefusesWhatItCannotResolve(t *testing.T) {
	held := NewToolRegistry()
	if err := held.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	sources := map[string]ToolProvider{"local": held}

	for name, refs := range map[string][]common.ToolBinding{
		"an unknown source":  {{Source: "nowhere", Name: "list_pods"}},
		"an unknown tool":    {{Source: "local", Name: "wait"}},
		"a tool named twice": {{Source: "local", Name: "list_pods"}, {Source: "local", Name: "list_pods"}},
	} {
		if _, err := SelectTools(refs, sources); err == nil {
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
	if _, err := resolveModelRef(context.Background(), "nowhere/gpt-5", scriptedModels, nil, nil, inmeminfra.NewMemMediaStore()); err == nil {
		t.Error("settings naming a model source nothing holds resolved")
	}
}

// roleLLM is a named model that carries the task role it was built with, the
// way an encoder-backed client takes it as a construction option.
type roleLLM struct {
	namedLLM
	role string
}

// A definition's task_role travels to the model client that can carry it, so
// a task-opened arc reaches the model under the named role. A client without
// the setter, or a role nobody defines, is a settings error rather than a
// silent fallback to user.
func TestFileResolverAppliesTaskRoleToTheModel(t *testing.T) {
	roleModels := MapModelResolvers{
		"test": func(ctx context.Context, name, credential string, media common.MediaStore, taskRole string) (LLM, error) {
			if taskRole != "" && taskRole != "user" && taskRole != "developer" && taskRole != "system" {
				return nil, fmt.Errorf("unknown role %q", taskRole)
			}
			if taskRole == "user" {
				taskRole = ""
			}
			return &roleLLM{namedLLM: namedLLM{name: name}, role: taskRole}, nil
		},
	}
	roleCatalog := MapModelCatalog{
		"test/gpt-5": {Ref: "test/gpt-5", ContextWindow: 90000, DefaultTaskRole: "developer"},
	}
	write := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "agents.json")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write settings: %v", err)
		}
		return path
	}

	path := write(t, `{"system_prompt":"p","model":"test/gpt-5"}`)
	resolver := NewFileResolver(path, nil, nil, nil, roleModels, roleCatalog, nil)
	_, err := resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	llm, err := resolveModelRef(context.Background(), "test/gpt-5", roleModels, roleCatalog, nil, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if role := llm.(*roleLLM).role; role != "developer" {
		t.Errorf("task role = %q, want developer", role)
	}

	// No role in the catalog: the client keeps its default.
	path = write(t, `{"system_prompt":"p","model":"test/gpt-5"}`)
	resolver = NewFileResolver(path, nil, nil, nil, roleModels, nil, nil)
	if _, err = resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	llm, err = resolveModelRef(context.Background(), "test/gpt-5", roleModels, nil, nil, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if role := llm.(*roleLLM).role; role != "" {
		t.Errorf("task role = %q, want unset when the catalog names none", role)
	}

	// A role the client refuses is a resolution error.
	path = write(t, `{"system_prompt":"p","model":"test/gpt-5"}`)
	bogusCatalog := MapModelCatalog{"test/gpt-5": {Ref: "test/gpt-5", ContextWindow: 90000, DefaultTaskRole: "bogus"}}
	resolver = NewFileResolver(path, nil, nil, nil, roleModels, bogusCatalog, nil)
	if _, err = resolveModelRef(context.Background(), "test/gpt-5", roleModels, bogusCatalog, nil, inmeminfra.NewMemMediaStore()); err == nil {
		t.Error("an unknown default task role resolved")
	}

	// A factory that ignores the role builds a client with the default role.
	path = write(t, `{"system_prompt":"p","model":"test/gpt-5"}`)
	resolver = NewFileResolver(path, nil, nil, nil, scriptedModels, roleCatalog, nil)
	if _, err = resolver.ResolveAgent(context.Background(), testAgentID); err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	llm, err = resolveModelRef(context.Background(), "test/gpt-5", scriptedModels, roleCatalog, nil, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if _, isNamed := llm.(*namedLLM); !isNamed {
		t.Errorf("client = %T, want the factory's namedLLM", llm)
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
	wideCatalog := MapModelCatalog{"test/gpt-4o": {Ref: "test/gpt-4o", ContextWindow: 90000}}
	resolver := NewFileResolver(path, nil, nil, nil, scriptedModels, wideCatalog, nil)
	agent, err := resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	cfg := agent.config
	if !cfg.Compaction.Enabled {
		t.Error("compaction is off for a prune method in the definition")
	}
	if cfg.Model.ContextWindow != 90000 {
		t.Errorf("context window = %d, want the catalog's 90000", cfg.Model.ContextWindow)
	}
	if cfg.Compaction.HigherBudget != 90000-ContextWindowReserve {
		t.Errorf("higher budget = %d, want the context window less the reserve (%d)", cfg.Compaction.HigherBudget, 90000-ContextWindowReserve)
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
	prune, ok := c.Compactor.(*pruneCompactor)
	if !ok {
		t.Fatalf("compactor = %T, want the prune compactor for the prune method", c.Compactor)
	}
	if c.Method != CompactionMethodPrune {
		t.Errorf("method = %q, want prune", c.Method)
	}
	if c.ModelRef != "" {
		t.Errorf("prune resolved a model ref %q, want none — prune resolves no model", c.ModelRef)
	}
	if prune.limits.KeepRecentTokens != 500 || prune.limits.MaxToolResultChars != 2000 || prune.limits.ArcThresholdTokens != -1 {
		t.Errorf("compactor limits = %+v, want the settings' 500/2000 and the -1 default", prune.limits)
	}

	// A settings file with no compaction block disables compaction.
	plain := filepath.Join(t.TempDir(), "plain.json")
	if err := os.WriteFile(plain, []byte(settingsJSON("p", "unknown-model")), 0o644); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	resolver = NewFileResolver(plain, nil, nil, nil, scriptedModels, nil, nil)
	agent, err = resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if agent.config.Compaction.Enabled || agent.config.compactionEnabled() {
		t.Errorf("compaction is on without a block: %+v", agent.config)
	}
	if _, err := resolver.ResolveCompaction(context.Background(), testAgentID, inmeminfra.NewMemMediaStore()); err == nil {
		t.Error("ResolveCompaction succeeded without a compaction block")
	}
	if agent.config.Model.ContextWindow != DefaultContextWindow {
		t.Errorf("context window = %d, want the catalog default %d for an unknown model", agent.config.Model.ContextWindow, DefaultContextWindow)
	}
}

// fakeSkillSource holds canned skills by name.
type fakeSkillSource map[string]Skill

func (s fakeSkillSource) Get(name string) (Skill, bool) {
	skill, ok := s[name]
	return skill, ok
}

func testSkillSource() fakeSkillSource {
	return fakeSkillSource{
		"git-workflow": {Name: "git-workflow", Description: "Commit and push this repo's way"},
		"deploy":       {Name: "deploy", Description: "Deploy the service"},
	}
}

// The skills a definition names are the skills the agent offers, in the order
// they are named, each held by the source that names it — the tool selection's
// mirror.
func TestSelectSkillsOffersTheNamedSkillsFromTheirSources(t *testing.T) {
	sources := map[string]SkillSource{"local": testSkillSource()}
	selected, err := SelectSkills([]common.SkillBinding{
		{Source: "local", Name: "deploy"},
		{Source: "local", Name: "git-workflow"},
	}, sources)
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
	if _, ok := selected.Get("other"); ok {
		t.Error("a skill the definition did not name is offered")
	}
}

func TestSelectSkillsRefusesWhatItCannotResolve(t *testing.T) {
	sources := map[string]SkillSource{"local": testSkillSource()}
	for name, refs := range map[string][]common.SkillBinding{
		"an unknown source":   {{Source: "nowhere", Name: "deploy"}},
		"an unknown skill":    {{Source: "local", Name: "other"}},
		"a skill named twice": {{Source: "local", Name: "deploy"}, {Source: "local", Name: "deploy"}},
	} {
		if _, err := SelectSkills(refs, sources); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// The skills block resolves into the agent: the catalog is appended to the
// prompt at build, and load_skill is offered. A skill the process does not
// hold is a settings error, like a tool it does not hold.
func TestFileResolverResolvesTheSkillsBlock(t *testing.T) {
	write := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "agents.json")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write settings: %v", err)
		}
		return path
	}
	skillSources := map[string]SkillSource{"local": testSkillSource()}

	path := write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"skills": [{"source": "local", "name": "git-workflow"}]
	}`)
	resolver := NewFileResolver(path, nil, skillSources, nil, scriptedModels, nil, nil)
	agent, err := resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if agent.skills == nil {
		t.Fatal("the agent holds no skills")
	}
	if !strings.Contains(agent.systemPrompt, "<name>git-workflow</name>") {
		t.Errorf("the prompt has no catalog for the named skill:\n%s", agent.systemPrompt)
	}
	if _, ok := agent.tools.Get(LoadSkillToolName); !ok {
		t.Error("load_skill is not offered")
	}

	// A skill no source holds refuses the whole definition.
	path = write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"skills": [{"source": "local", "name": "other"}]
	}`)
	resolver = NewFileResolver(path, nil, skillSources, nil, scriptedModels, nil, nil)
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming a skill nothing holds resolved")
	}

	// No skills block: no catalog, no load_skill.
	path = write(t, settingsJSON("p", "gpt-5"))
	resolver = NewFileResolver(path, nil, skillSources, nil, scriptedModels, nil, nil)
	agent, err = resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if agent.skills != nil || strings.Contains(agent.systemPrompt, "available_skills") {
		t.Errorf("an agent built without a skills block carries skills: %q", agent.systemPrompt)
	}
	if _, ok := agent.tools.Get(LoadSkillToolName); ok {
		t.Error("load_skill is offered without a skills block")
	}
}

// testTaskSource returns one task source holding two canned kinds.
func testTaskSource() TaskSource {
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
	sources := map[string]TaskSource{"local": testTaskSource()}
	selected, err := SelectTasks([]common.TaskBinding{
		{Source: "local", Name: "migrator"},
		{Source: "local", Name: "auditor"},
	}, sources)
	if err != nil {
		t.Fatalf("SelectTasks: %v", err)
	}
	names := make([]string, 0, 2)
	for _, meta := range selected.All() {
		names = append(names, meta.Name)
	}
	if !slices.Equal(names, []string{"migrator", "auditor"}) {
		t.Errorf("offered %v, want the named tasks in the named order", names)
	}
	if _, ok := selected.Get("other"); ok {
		t.Error("a task the definition did not name is offered")
	}
}

// A kind the source does not hold has no way to be started, so selecting it is
// refused rather than offered — the "never declared without a way to start it"
// rule, at the point a definition picks its tasks.
func TestSelectTasksRefusesWhatItCannotResolve(t *testing.T) {
	sources := map[string]TaskSource{"local": testTaskSource()}
	for name, refs := range map[string][]common.TaskBinding{
		"an unknown source":  {{Source: "nowhere", Name: "auditor"}},
		"an unknown task":    {{Source: "local", Name: "other"}},
		"a task named twice": {{Source: "local", Name: "auditor"}, {Source: "local", Name: "auditor"}},
	} {
		if _, err := SelectTasks(refs, sources); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// A cancel or an answer reaches the source that started the task, not whichever
// source is asked first.
func TestSelectedTasksRouteCancelToTheStartingSource(t *testing.T) {
	a := &fakeController{}
	b := &fakeController{}
	sources := map[string]TaskSource{
		"a": &fakeTaskSource{kinds: map[string]common.TaskMetadata{"ta": {Name: "ta"}}, TaskController: a},
		"b": &fakeTaskSource{kinds: map[string]common.TaskMetadata{"tb": {Name: "tb"}}, TaskController: b},
	}
	selected, err := SelectTasks([]common.TaskBinding{{Source: "a", Name: "ta"}, {Source: "b", Name: "tb"}}, sources)
	if err != nil {
		t.Fatalf("SelectTasks: %v", err)
	}

	ref := common.TaskRef{SessionID: "s", ID: "task-1"}
	if _, err := selected.Start(context.Background(), "tb", ref, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Routing is by the task's kind name, which the log holds — the selection
	// keeps no per-task state.
	combiner, ok := selected.(taskSourceForName)
	if !ok {
		t.Fatal("the selected set does not resolve sources by kind name")
	}
	src, ok := combiner.SourceForTaskName("tb")
	if !ok {
		t.Fatal("no source for kind tb")
	}
	addr := common.TaskAddress{SessionID: "s", ExternalRef: "task-1"}
	if err := src.Cancel(context.Background(), addr, "done"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if len(a.cancelled) != 0 || len(b.cancelled) != 1 {
		t.Errorf("cancelled a=%v b=%v, want only source b's task reached", a.cancelled, b.cancelled)
	}

	// A kind the selection does not hold has no source to route to.
	if _, ok := combiner.SourceForTaskName("elsewhere"); ok {
		t.Error("a source was resolved for a kind that was never selected")
	}
}

// The tasks block resolves into the agent: one tool per kind plus the three
// that address a running task, and the resolver hands the same set back for
// the ingress's metadata. A task the process does not hold is a settings
// error, like a tool it does not hold.
func TestFileResolverResolvesTheTasksBlock(t *testing.T) {
	write := func(t *testing.T, body string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "agents.json")
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write settings: %v", err)
		}
		return path
	}
	taskSources := map[string]TaskSource{"local": testTaskSource()}

	path := write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"tasks": [{"source": "local", "name": "auditor"}]
	}`)
	resolver := NewFileResolver(path, nil, nil, taskSources, scriptedModels, nil, nil)
	agent, err := resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if agent.tasks == nil {
		t.Fatal("the agent holds no tasks")
	}
	want := []string{"auditor", events.CancelTaskToolName, events.ProvideTaskInputToolName, events.PollTaskStateToolName}
	if got := toolNames(taskToolSet{agent.tasks}.All()); !slices.Equal(got, want) {
		t.Errorf("tools = %v, want %v", got, want)
	}
	// A task no source holds refuses the whole definition.
	path = write(t, `{
		"system_prompt": "a prompt",
		"model": "test/gpt-5",
		"tasks": [{"source": "local", "name": "other"}]
	}`)
	resolver = NewFileResolver(path, nil, nil, taskSources, scriptedModels, nil, nil)
	if _, err := resolver.ResolveAgent(context.Background(), testAgentID); err == nil {
		t.Error("settings naming a task nothing holds resolved")
	}

	// No tasks block: no task tools, and Tasks reports none.
	path = write(t, settingsJSON("p", "gpt-5"))
	resolver = NewFileResolver(path, nil, nil, taskSources, scriptedModels, nil, nil)
	agent, err = resolver.ResolveAgent(context.Background(), testAgentID)
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if agent.tasks != nil {
		t.Error("an agent built without a tasks block carries tasks")
	}
}

// The lease is required, not defaulted: a nil lease is refused, because a
// wrong default would run an arc twice. The caller states its serialization
// — NoopLease for a one-shot process, MemArcLease in-process, a real lease
// across processes.
func TestNewArcWorkerRefusesANilLease(t *testing.T) {
	store := &logStore{}
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	ag, err := NewAgentLoop(nil, nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	if _, err := NewArcWorker(store, store, NewFixedResolver(ag), nil, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil); err == nil {
		t.Fatal("NewArcWorker with a nil lease succeeded, want a refusal")
	}
}

// recordingSecrets records the actor and key of every Get, so a test can see
// whose credential a resolution asked for and under what key.
type recordingSecrets struct {
	gotActor users.Actor
	gotKey   string
}

func (r *recordingSecrets) Get(ctx context.Context, key string) (string, error) {
	r.gotActor, r.gotKey = users.ActorFrom(ctx), key
	return "cred-for-" + r.gotActor.UserID, nil
}

func TestResolveModelResolvesCredentialPerActorUnderTheRef(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(`{"system_prompt":"p","model":"test/gpt-5"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	var gotCredential string
	models := MapModelResolvers{
		"test": func(ctx context.Context, name, credential string, media common.MediaStore, taskRole string) (LLM, error) {
			gotCredential = credential
			return &namedLLM{name: name}, nil
		},
	}
	secrets := &recordingSecrets{}

	alice := users.Actor{UserID: "alice", TenantID: "acme"}
	llm, err := resolveModelRef(users.ContextWithActor(context.Background(), alice), "test/gpt-5", models, nil, secrets, inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if llm.(*namedLLM).name != "gpt-5" {
		t.Errorf("factory built %q, want gpt-5", llm.(*namedLLM).name)
	}
	if secrets.gotActor != alice {
		t.Errorf("credential resolved for actor %+v, want the full struct %+v (tenant included)", secrets.gotActor, alice)
	}
	if secrets.gotKey != "test/gpt-5" {
		t.Errorf("secret key = %q, want the model ref verbatim", secrets.gotKey)
	}
	if gotCredential != "cred-for-"+secrets.gotActor.UserID {
		t.Errorf("factory got credential %q, want the one resolved for the actor", gotCredential)
	}
}
