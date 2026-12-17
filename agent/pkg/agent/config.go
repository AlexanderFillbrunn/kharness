package agent

import (
	"errors"
	"fmt"
	"log/slog"

	"fillbrunn.ai/kube-agent/proto/pkg/common"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// AgentConfig is what an agent is built with, and holds nothing that differs
// from one run to the next. It is the enriched form of an agent definition:
// produced by the resolver, every field concrete — no refs, no unset values.
// Following a run is not here: notification hangs off the persistor, so an
// agent has no idea whether anybody is watching. See common.EventSink and
// docs/EVENT-SINK.md.
type AgentConfig struct {
	SystemPrompt string `yaml:"system_prompt"`

	// ToolingPrompt controls whether the synthesized tooling sections
	// (skills catalog, async tasks, interrupts, deferred tools) are
	// appended to SystemPrompt. Nil means the default: append. Set false to
	// send only the configured prompt.
	ToolingPrompt *bool `yaml:"tooling_prompt,omitempty"`

	// Model is the run's model with its resolved catalog facts: context
	// window, API, reasoning, default task role.
	Model Model `yaml:"model"`

	// Compaction is the fully resolved compaction block: whether the checks
	// run at all and the budgets and limits they are drawn under. Which
	// compactor runs is not here — it is a property of the compaction
	// worker's plan, resolved from the definition, not of the agent.
	Compaction CompactionConfig `yaml:"compaction"`

	// MaxParallelToolCalls caps how many read-only calls one wave of a tool
	// step runs at once. Zero means DefaultMaxParallelToolCalls, negative
	// means no cap, and one is fully sequential. See docs/PARALLEL-TOOLS.md.
	MaxParallelToolCalls int `yaml:"max_parallel_tool_calls"`
}

// CompactionConfig is the resolved compaction block of an AgentConfig.
type CompactionConfig struct {
	// Enabled says whether the compaction checks run at all: no budget is
	// checked and no request is written when it is false.
	Enabled bool `yaml:"enabled"`

	// LowerBudget is the token count that triggers a compaction request,
	// checked after every round. It sits well below what the provider
	// accepts. Default at enrich: Model.ContextWindow * 3/4.
	LowerBudget int `yaml:"lower_budget"`

	// HigherBudget is the token count that suspends runs, checked at
	// admission and between rounds. It sits just below the context window of
	// the run's model, leaving a reserve for one more tool result. Default at
	// enrich: Model.ContextWindow - ContextWindowReserve.
	HigherBudget int `yaml:"higher_budget"`

	// TranscriptLimits are the limits the run's and the compaction worker's
	// projections of the log are drawn under; shared with the compaction worker.
	TranscriptLimits
}

// DefaultMaxParallelToolCalls is how many read-only calls run at once when
// the config says nothing.
const DefaultMaxParallelToolCalls = 4

// parallelCap resolves MaxParallelToolCalls: the configured value where it is
// positive, the default for zero, and -1 (no cap) for negative.
func (c *AgentConfig) parallelCap() int {
	switch {
	case c.MaxParallelToolCalls < 0:
		return -1
	case c.MaxParallelToolCalls == 0:
		return DefaultMaxParallelToolCalls
	default:
		return c.MaxParallelToolCalls
	}
}

// AgentOption configures parts of an agent that not every agent has.
type AgentOption func(*AgentLoop) error

// WithLogging gives an agent the logger its runs report to: lifecycle at
// Info, per-round and per-event detail at Debug, recoverable degradation at
// Warn, failures at Error. Each run's lines carry the arc as an attribute,
// and the run's logger rides on the context every hook receives, so hooks
// log to it with LoggerFrom(ctx). Nil leaves the agent without a logger: its
// runs then take the logger from the run's context — the worker's when the
// run came through ArcWorker.Work (see WithLogger) — and discard where there
// is none. An agent given one logs to it even when the run arrives through a
// worker with a logger of its own.
func WithLogging(logger *slog.Logger) AgentOption {
	return func(a *AgentLoop) error {
		a.logger = logger
		return nil
	}
}

// WithTasks gives an agent the set of task kinds its sources built, together
// with the controller that starts and reaches them: a set never comes without
// its controller, so the two are one option. Only one set may carry a
// controller — compose several sources beforehand with CombineTaskSources and
// pass the resulting pair once; a second controller is refused. A nil
// controller adds kinds without a controller — a run may still bring its own
// via RunOptions.Controller. A nil set is refused.
func WithTasks(tasks common.TaskSet, controller common.TaskController) AgentOption {
	return func(a *AgentLoop) error {
		if tasks == nil || len(tasks.All()) == 0 {
			return errors.New("tasks need a set with metadata to offer")
		}
		merged, err := common.Merge[common.Task](a.tasks, tasks)
		if err != nil {
			return err
		}
		a.tasks = merged
		if controller != nil {
			if a.taskController != nil {
				return errors.New("a second task controller: compose sources with CombineTaskSources and pass the pair once")
			}
			a.taskController = controller
		}
		return nil
	}
}

// WithAgentTaskController gives an agent a controller for running tasks
// (cancel, provide input) when a run brings none of its own — for hosts that
// build their task set elsewhere and have no source composite to pair.
func WithAgentTaskController(controller common.TaskController) AgentOption {
	return func(a *AgentLoop) error {
		a.taskController = controller
		return nil
	}
}

// WithSkills gives an agent the skills its definition names. The model-facing
// halves are derived once at NewAgentLoop: the catalog in the assembled system
// prompt, and the load_skill tool, which NewAgentLoop folds into the tool
// set. A nil or empty set means no skills and changes nothing.
func WithSkills(skills SkillSet) AgentOption {
	return func(a *AgentLoop) error {
		if skills == nil || len(skills.All()) == 0 {
			return nil
		}
		a.skills = skills
		return nil
	}
}

// NewAgentLoop builds an agent from the parts it runs on. A nil config or tool
// provider means no system prompt and an empty registry. The agent holds no
// model: the worker resolves one per run — the credential for the run's
// actor, the run's session media store built in — and hands it over as
// RunOptions.LLM.
// WithTools gives an agent the tools its definition names. Nil means none.
func WithTools(tools ToolSet) AgentOption {
	return func(a *AgentLoop) error {
		if tools == nil {
			return nil
		}
		// The model picks by name and the agent routes by name, so one name
		// held by both sets is refused by the merge.
		merged, err := common.Merge[*Tool](a.tools, tools)
		if err != nil {
			return err
		}
		a.tools = merged
		return nil
	}
}

func NewAgentLoop(config *AgentConfig, options ...AgentOption) (*AgentLoop, error) {
	if config == nil {
		config = &AgentConfig{}
	}

	agent := &AgentLoop{config: config, systemPrompt: config.SystemPrompt}
	for _, option := range options {
		if err := option(agent); err != nil {
			return nil, err
		}
	}

	// The tooling sections are assembled once, after the options have
	// recorded the sets they describe — unless the config opts out.
	if toolingPromptEnabled(config) {
		agent.systemPrompt = assembleSystemPrompt(config.SystemPrompt, agent)
	}

	// The logger is tagged where it was set: an agent built with WithLogging
	// logs as the agent component, one without keeps nil and its runs take
	// the logger from their context (see Run).
	if agent.logger != nil {
		agent.logger = agent.logger.With("component", "agent")
	}

	// The skills' load_skill tool is one more tool by name, added through the
	// same builder union, so a tool registered under that name collides with
	// it the way two tools with one name do.
	if agent.skills != nil {
		merged, err := common.Merge[*Tool](agent.tools, NewToolSet([]*Tool{loadSkillTool(agent.skills)}))
		if err != nil {
			return nil, err
		}
		agent.tools = merged
	}

	logger := agent.logger
	if logger == nil {
		logger = slog.Default()
	}
	// Names come from remote sources we don't control, so an overlong one is
	// dropped with a warning, not a build failure.
	toolNames := map[string]bool{}
	var tools []*Tool
	for _, t := range agent.toolsOrNil() {
		if len(t.Name) > common.MaxToolNameLen {
			logger.Warn("dropping tool with an overlong name", "tool", t.Name, "len", len(t.Name), "limit", common.MaxToolNameLen)
			continue
		}
		toolNames[t.Name] = true
		tools = append(tools, t)
	}
	if len(tools) != len(agent.toolsOrNil()) {
		agent.tools = NewToolSet(tools)
	}
	if agent.tasks != nil {
		var kinds []common.Task
		for _, task := range agent.tasks.All() {
			if n := len(events.StartTaskToolPrefix + task.Name); n > common.MaxToolNameLen {
				logger.Warn("dropping task kind with an overlong tool name", "task", task.Name, "len", n, "limit", common.MaxToolNameLen)
				continue
			}
			kinds = append(kinds, task)
		}
		if len(kinds) != len(agent.tasks.All()) {
			agent.tasks = common.NewTaskSet(kinds)
		}
		seen := map[string]bool{}
		for _, task := range agent.tasks.All() {
			if seen[task.Name] {
				return nil, fmt.Errorf("%s is offered by two task sources", task.Name)
			}
			seen[task.Name] = true
			if toolNames[events.StartTaskToolPrefix+task.Name] {
				return nil, fmt.Errorf("%s is registered as both a tool and a task", task.Name)
			}
		}
		for _, name := range []string{events.CancelTaskToolName, events.ProvideTaskInputToolName, events.PollTaskStateToolName} {
			if toolNames[name] {
				return nil, fmt.Errorf("%s is registered as a tool and is one of the tools tasks are addressed with", name)
			}
		}
	}
	// A configured interrupt is a tool by name, so it collides with a
	// registered tool and with a task kind the same way.
	for _, spec := range agent.interruptSpecs {
		if toolNames[spec.Name] {
			return nil, fmt.Errorf("%s is registered as a tool and is configured as an interrupt", spec.Name)
		}
		if agent.tasks != nil {
			for _, task := range agent.tasks.All() {
				if task.Name == spec.Name {
					return nil, fmt.Errorf("%s is registered as a task and is configured as an interrupt", spec.Name)
				}
			}
		}
	}

	return agent, nil
}
