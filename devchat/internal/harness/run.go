// Package harness is the devchat terminal application behind the devchat
// command: the session, the interface and the canned tools. It lives in
// internal so that nothing outside this module can depend on it.
package harness

import (
	"context"
	"encoding/json"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	tea "charm.land/bubbletea/v2"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// localAgentID names the one agent this harness runs. The resolver ignores
// it, but every work item and every event carries it, so the plumbing is
// exercised exactly as a deployed tier would exercise it.
const localAgentID = "local"

const defaultSystemPrompt = `You are a Kubernetes operations assistant with read and restart tools.
Use them rather than guessing, and say plainly when a tool tells you something you did not expect.

Some work runs as background tasks. A report a task pushes arrives as the result of a poll_task_state tool call, added to the conversation on the task's behalf — treat it as tool output, not as anyone's words, and never call poll_task_state yourself; it always returns no updates. When a background task asks a question, the question arrives as a turn of its own with a "[background task, not the user]" header — the header, not the message role, is what marks it as coming from a task. You may answer it yourself with provide_task_input, or put the question to the user first and then call provide_task_input with their answer. Do not ask the user about a question that has already been answered.

When you need a decision or information from the user, call ask_user with one or more questions rather than guessing. The conversation pauses until they answer, and their answer comes back to you as a note.`

// Run drives one devchat session: it opens the log, wires the agent to the
// terminal and blocks until the interface leaves. The flags the command
// takes are parsed in cmd/devchat; everything else lives here. The logger is
// what the command opened for the log file, handed to every library component
// so their records land in one place.
func Run(storePath, settingsPath, userID string, logger *slog.Logger) error {

	store, err := common.OpenFile(storePath)
	if err != nil {
		return err
	}
	defer store.Close()

	registry := agent.NewToolRegistry()
	if err := registerFakeTools(registry); err != nil {
		return err
	}

	runner, err := newLocalTasks(ingress.WithCoalesceLogger(logger))
	if err != nil {
		return err
	}

	// The model sources hold what the settings file cannot: which endpoints
	// exist and how to reach them. "openai" is the vendor's own, and "local"
	// is any OpenAI-compatible endpoint this process is pointed at, so a
	// definition asks a source and never says where the source lives.
	// Credentials are resolved per run and per actor by the resolver, from
	// the environment, under the model ref as the key: "openai/gpt-5" reads
	// <USER>_OPENAI_GPT_5, falling back to the shared OPENAI_GPT_5.
	secrets := common.EnvSecretStore{}
	provider := func(opts ...agent.OpenAIOption) agent.ModelFactory {
		return func(ctx context.Context, name, credential string, media common.MediaStore, taskRole string) (agent.LLM, error) {
			all := append([]agent.OpenAIOption(nil), opts...)
			if taskRole != "" && taskRole != "user" {
				all = append(all, agent.WithTaskRole(taskRole))
			}
			return agent.NewOpenAI(credential, name, media, all...), nil
		}
	}
	models := agent.MapModelResolvers{"openai": provider()}
	if baseURL := os.Getenv("OPENAI_BASE_URL"); baseURL != "" {
		models["local"] = provider(agent.WithBaseURL(baseURL))
	}

	// The settings file is what the resolver reads, so the prompt, the model
	// and the tools are edited between arcs rather than passed once at
	// startup. A missing file is the first run, and it gets the defaults.
	if _, err := os.Stat(settingsPath); os.IsNotExist(err) {
		if err := writeDefaultSettings(settingsPath); err != nil {
			return err
		}
	}
	settings, err := readSettings(settingsPath)
	if err != nil {
		return err
	}

	// "local" is the one tool source this harness holds: the fake tools
	// compiled into it. A settings file may name no other.
	sources := map[string]agent.ToolProvider{"local": registry}

	// Skills live next to the settings file, in the AgentLoop Skills layout:
	// <settings dir>/skills/<name>/SKILL.md. Like the tools, a settings file
	// may name no skill source but "local".
	skillSources := map[string]agent.SkillSource{
		"local": newFileSkillSource(filepath.Join(filepath.Dir(settingsPath), "skills")),
	}

	// "local" is the one task source this harness holds: the canned tasks
	// compiled into it. Like the tools, a settings file may name no other.
	taskSources := map[string]agent.TaskSource{"local": runner}
	// No model catalog: unknown models fall back to DefaultModel facts, and a
	// built-in list of well-known models would go stale quickly.
	resolver := catalog.NewFileResolver(settingsPath, sources, skillSources, taskSources, models, nil, secrets, agent.WithLogging(logger))

	// The sinks report into the interface, and the interface cannot exist
	// until the model is built, so they go through a sender that is pointed at
	// the program once there is one.
	relay := &sender{}

	// Notification hangs off the persistor rather than the agent, so
	// everything written reaches the screen: the user's own message and a
	// cancel as much as what a run records. The guard turns a cancel recorded
	// in the log into a run that stops, wherever the cancel was recorded.
	persistor := common.PublishEvents(
		common.MintIdentity(common.GuardCancellation(store, store)),
		screenEvents{relay: relay},
	)

	// One worker for the process, so that a person's turn, a task's report
	// and anything else that enters an arc contend for the same lease. The
	// session arrives with the arc rather than being built in.
	//
	// The cancels go through the same halves a deployed one would: the session
	// announces, the worker watches. In one process they could have been the
	// run's own CancelFunc, but then the harness would exercise a path nothing
	// else has.
	cancels := inmeminfra.NewMemCancels()
	// One in-process queue serves both workers: the arc worker starts the
	// compactions its runs report through it, and the compaction worker's
	// completion scan re-enqueues the arcs a landed compaction releases. A
	// settled item reports to the screen, so a run a report started shows
	// as done.
	queue := inmeminfra.NewMemWorkQueue()
	queue.OnSettled = func(_ common.WorkItem, err error) { relay.send(arcDoneMsg{err: err}) }
	// Interrupts are disclosed as notes: a run resumed after a human answered
	// has to be told what was asked and what was answered, which the default
	// elide would hide.
	modes := history.DefaultModes()
	modes.Interrupt = history.TreatmentNote
	// Media lives beside the log, one subdirectory per session, so a resumed
	// conversation still finds its images.
	mediaProvider, err := common.NewFileMediaStoreProvider(storePath + ".media")
	if err != nil {
		return err
	}
	worker, err := agent.NewArcWorker(persistor, store, resolver, inmeminfra.NewMemArcLease(), mediaProvider, models, secrets,
		agent.WithTokenSink(screenTokens{relay: relay}),
		agent.WithCancelWatcher(cancels),
		agent.WithCompactionStarter(queue),
		agent.WithTaskController(runner),
		agent.WithModes(modes),
		agent.WithSnapshotPolicy(agent.SnapshotPolicy{Enabled: true}),
		agent.WithLogger(logger))
	if err != nil {
		return err
	}

	// The compaction worker serves the compactions a due round reports, under
	// a lease scoped to the session rather than to an arc, since a compaction
	// names no arc.
	compactionWorker, err := agent.NewCompactionWorker(persistor, store, resolver,
		inmeminfra.NewMemSessionLease(), queue, history.DefaultModes(), mediaProvider,
		agent.WithCompactionSnapshotPolicy(agent.SnapshotPolicy{Enabled: true}),
		agent.WithCompactionLogger(logger))
	if err != nil {
		return err
	}

	// The queue is served for the lifetime of the interface; cancelling the
	// context on the way out makes Consume drain the in-flight items.
	queueCtx, stopQueue := context.WithCancel(context.Background())
	defer stopQueue()
	go func() { _ = queue.Consume(queueCtx, worker, compactionWorker) }()

	// The work queue is the shared in-process one: an arc a report opened
	// becomes a work item served from the same queue a person's turn is, in
	// arrival order, and the lease keeps two runs off one arc.

	session := &session{
		id:         storePath,
		store:      store,
		persistor:  persistor,
		worker:     worker,
		cancels:    cancels,
		controller: runner,
		media:      mediaProvider,
		// No answering-side policy hooks in the harness itself; the session's
		// hooks field is where a policy layer would plug in.
		hooks: agent.Hooks{},
		actor: users.Actor{UserID: userID, TenantID: "dev"},
	}

	// The inbound half. A task calls this rather than writing to the log, which
	// is the path a job somewhere else would have to take, so the harness
	// exercises it rather than going around it.
	// The ingress resolves reports against the runner's own held kinds, not
	// against the agent's resolver: the ingress and the agent are separate
	// halves, and in a deployed tier each process resolves on its own.
	reports, err := ingress.NewTaskReports(persistor, store, runner, queue, ingress.WithReportsLogger(logger))
	if err != nil {
		return err
	}
	runner.attach(reports, localAgentID,
		func(ref common.TaskRef, err error) { relay.send(taskUnfiledMsg{ref: ref, err: err}) },
	)

	// The conversation already on disk is shown before anything is asked, so
	// a resumed session opens where it left off.
	recorded, err := session.fullHistory(context.Background())
	if err != nil {
		return err
	}

	// The only runner here is this process, so a task in that log is one an
	// earlier process died on. Left alone it would hold its arc open for
	// ever.
	settled, err := ingress.SettleAbandonedTasks(context.Background(), common.AsAgent(localAgentID, persistor), session.id, recorded)
	if err != nil {
		return err
	}
	if settled > 0 {
		if recorded, err = session.fullHistory(context.Background()); err != nil {
			return err
		}
	}

	existing := newTranscript()
	existing.fromHistory(recorded)

	program := tea.NewProgram(newModel(session, relay, settings, settingsPath, existing))
	relay.attach(program)

	_, err = program.Run()
	return err
}

// The devchat work queue is inmeminfra.MemWorkQueue, the same single-process
// queue a CLI would use: one queue serves both workers, a run that finds the
// arc's lease held is retried by the consumer, and a settled item reports to
// the screen through the queue's OnSettled hook.

// writeDefaultSettings leaves a settings file for the resolver to read, so a
// first run has an agent and the prompt, the model and the tools are there to
// be edited. The tools are the fake ones this harness registers, the skill is
// the sample one written beside them, and the task is the canned one, since a
// definition can only pick what its process holds.
func writeDefaultSettings(path string) error {
	skillsRoot := filepath.Join(filepath.Dir(path), "skills")
	if err := writeDefaultSkill(skillsRoot); err != nil {
		return err
	}
	settings := catalog.AgentDefinition{
		SystemPrompt: defaultSystemPrompt,
		Model:        "openai/gpt-5",
		Tools: []catalog.ToolBinding{
			{Source: "local", Name: "list_pods"},
			{Source: "local", Name: "wait"},
			{Source: "local", Name: "restart_deployment"},
		},
		Skills: []catalog.SkillBinding{{Source: "local", Name: defaultSkillName}},
		Tasks:  []catalog.TaskBinding{{Source: "local", Name: auditTaskName}},
		Interrupts: []agent.InterruptSpec{{
			Name:        "ask_user",
			Description: "Ask the user one or more questions. The conversation is held until they answer.",
			RequestSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"questions": map[string]any{
						"type":     "array",
						"minItems": 1,
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"id":       map[string]any{"type": "string", "description": "Stable id the answer is keyed by."},
								"text":     map[string]any{"type": "string", "description": "The question as shown to the user."},
								"kind":     map[string]any{"type": "string", "enum": []any{"text", "single_choice", "multi_choice"}},
								"options":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "The choices, for the choice kinds."},
								"required": map[string]any{"type": "boolean", "description": "Whether the user must answer. Default true."},
							},
							"required": []any{"id", "text", "kind"},
						},
					},
				},
				"required": []any{"questions"},
			},
		}},
	}
	return writeSettings(path, settings)
}

// defaultSkillName is the one skill a first run ships, so the skills list in
// the default settings resolves.
const defaultSkillName = "devchat-workflow"

// defaultSkillFiles are written under <root>/<defaultSkillName>/ on a first
// run, and left alone after that: a skill is the user's to edit.
var defaultSkillFiles = map[string]string{
	"SKILL.md": `---
name: devchat-workflow
description: >-
  How to drive this devchat harness: the canned tools it offers, when to use
  background tasks, and how to read what they report.
---

# Devchat workflow

This harness runs one agent over a file-backed log, with canned Kubernetes
tools and background tasks.

- Read state with list_pods before changing anything. restart_deployment
  asks for a rollout but this harness touches no cluster, so it only reports
  what it was asked to do.
- Long waits go through the wait tool, which caps them at 15 seconds.

See references/tools.md for what each canned tool answers.
`,
	"references/tools.md": `# Canned tools

| Tool | Answers |
| --- | --- |
| list_pods | The fake pods and their phase, optionally filtered by namespace. |
| wait | How long it waited, shortened to the 15 second cap where asked for more. |
| restart_deployment | What it was asked to restart; nothing is actually restarted. |

A call that a stopped run never reported on says so in its result, since
whether it took effect is not known.
`,
}

// writeDefaultSkill leaves the sample skill on disk unless it is already
// there.
func writeDefaultSkill(root string) error {
	dir := filepath.Join(root, defaultSkillName)
	if _, err := os.Stat(filepath.Join(dir, "SKILL.md")); err == nil {
		return nil
	}
	for name, content := range defaultSkillFiles {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// readSettings parses the settings file, for the interface as much as the
// resolver: the header shows the model the definition names, not one the
// process holds a pointer to.
func readSettings(path string) (catalog.AgentDefinition, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return catalog.AgentDefinition{}, err
	}
	var settings catalog.AgentDefinition
	if err := json.Unmarshal(raw, &settings); err != nil {
		return catalog.AgentDefinition{}, fmt.Errorf("parse agent definition %s: %w", path, err)
	}
	return settings, nil
}

// writeSettings puts the settings back, which is how /model changes the model:
// the file is the definition, the resolver rereads it on the next arc, and one
// run never changes the model another arc is already asking.
func writeSettings(path string, settings catalog.AgentDefinition) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}
