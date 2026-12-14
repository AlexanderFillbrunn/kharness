package agent

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/events"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// This file holds the model-facing half of async tasks: the source of what may
// be started, the two tools that address a task already running, how a call by
// name is classified, and the adapter that offers the kinds to the model. What
// a kind of task is lives in common as plain metadata, shared with the ingress;
// what is agent-only is the controller — process-bound, since it runs in the
// process that starts the task — held by the source the kind is picked from.
// The provider-shaped tool is generated from the metadata. What a running task
// reports goes through the ingress package, which is none of this package's
// business. Nothing here records what is running. That is the log, which only
// the agent reads and writes.

// TaskSource is one source of task kinds: the task-side ToolProvider. The
// metadata half (common.TaskSet, what a definition offers from it) is
// resolved by name; the controller half starts the source's kinds and
// reaches them once running. A definition can pick its tasks from the
// sources but never invent them, and a kind is never offered without the
// source that can start it.
// is itself a TaskSource.
type TaskSource interface {
	common.TaskSet

	// The controller starts a kind by name and reaches a running task by ref.
	common.TaskController
}

// combineTaskSets presents several task sets as one. When every set is a
// TaskSource the combination is one too: Start routes by kind name, and
// Cancel/ProvideInput are routed by the caller through SourceForTaskName,
// since the task's kind is in the log and the combiner holds no per-task
// state.
func combineTaskSets(sets ...common.TaskSet) common.TaskSet {
	var kept []common.TaskSet
	var sources []TaskSource
	allSources := true
	for _, set := range sets {
		if set == nil {
			continue
		}
		kept = append(kept, set)
		if src, ok := set.(TaskSource); ok {
			sources = append(sources, src)
		} else {
			allSources = false
		}
	}
	if allSources && len(sources) > 0 {
		return &combinedTaskSources{sources: sources}
	}
	return combinedTaskSet(kept)
}

type combinedTaskSet []common.TaskSet

func (c combinedTaskSet) All() []common.TaskMetadata {
	var all []common.TaskMetadata
	for _, set := range c {
		all = append(all, set.All()...)
	}
	return all
}

func (c combinedTaskSet) Get(name string) (common.TaskMetadata, bool) {
	for _, set := range c {
		if meta, ok := set.Get(name); ok {
			return meta, true
		}
	}
	return common.TaskMetadata{}, false
}

// combinedTaskSources is several TaskSources as one TaskSource. It holds no
// per-task state: which source started which task is a question the log
// answers (the task's kind), so routing by name needs no memory.
type combinedTaskSources struct {
	sources []TaskSource
}

// SourceForTaskName returns the source that holds one task kind.
func (c *combinedTaskSources) SourceForTaskName(name string) (TaskSource, bool) {
	for _, src := range c.sources {
		if _, ok := src.Get(name); ok {
			return src, true
		}
	}
	return nil, false
}

func (c *combinedTaskSources) All() []common.TaskMetadata {
	var all []common.TaskMetadata
	for _, src := range c.sources {
		all = append(all, src.All()...)
	}
	return all
}

func (c *combinedTaskSources) Get(name string) (common.TaskMetadata, bool) {
	for _, src := range c.sources {
		if meta, ok := src.Get(name); ok {
			return meta, true
		}
	}
	return common.TaskMetadata{}, false
}

func (c *combinedTaskSources) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	src, ok := c.SourceForTaskName(name)
	if !ok {
		return nil, fmt.Errorf("task not held by any source: %s", name)
	}
	return src.Start(ctx, name, ref, args)
}

func (c *combinedTaskSources) Cancel(ctx context.Context, addr common.TaskAddress, reason string) error {
	src, err := c.sourceFor()
	if err != nil {
		return err
	}
	return src.Cancel(ctx, addr, reason)
}

func (c *combinedTaskSources) ProvideInput(ctx context.Context, addr common.TaskAddress, requestID, input string) error {
	src, err := c.sourceFor()
	if err != nil {
		return err
	}
	return src.ProvideInput(ctx, addr, requestID, input)
}

// sourceFor is the fallback for a call that arrived without its kind: with
// one source that source is the only candidate.
func (c *combinedTaskSources) sourceFor() (TaskSource, error) {
	if len(c.sources) == 1 {
		return c.sources[0], nil
	}
	return nil, fmt.Errorf("the address carries no task kind, so the source cannot be told apart")
}

// taskSourceForName is implemented by controllers that combine several task
// sources and can name the source of one task kind.
type taskSourceForName interface {
	SourceForTaskName(name string) (TaskSource, bool)
}

// cancelAt routes a cancel to the source holding the task's kind when the
// controller can say which source that is, and to the controller itself
// otherwise. The address is the runner-facing one from the log.
func cancelAt(ctx context.Context, controller common.TaskController, name string, addr common.TaskAddress, reason string) error {
	if c, ok := controller.(taskSourceForName); ok {
		if src, ok := c.SourceForTaskName(name); ok {
			return src.Cancel(ctx, addr, reason)
		}
	}
	return controller.Cancel(ctx, addr, reason)
}

// provideInputAt is cancelAt for an answer to a waiting task.
func provideInputAt(ctx context.Context, controller common.TaskController, name string, addr common.TaskAddress, requestID, input string) error {
	if c, ok := controller.(taskSourceForName); ok {
		if src, ok := c.SourceForTaskName(name); ok {
			return src.ProvideInput(ctx, addr, requestID, input)
		}
	}
	return controller.ProvideInput(ctx, addr, requestID, input)
}

// taskToolSet offers a task metadata set's kinds to the model, plus the two
// tools that address a task already running. The two are synthesized, since
// they are the same tools whatever tasks exist.
type taskToolSet struct {
	tasks TaskSet
}

// All returns one tool per kind of task, plus the three that address a task
// already running.
func (s taskToolSet) All() []*mcp.Tool {
	if s.tasks == nil || len(s.tasks.All()) == 0 {
		// With no tasks to start there is nothing to cancel, answer or poll.
		return nil
	}
	kinds := s.tasks.All()
	tools := make([]*mcp.Tool, 0, len(kinds)+3)
	for _, task := range kinds {
		tools = append(tools, toolFor(task.Metadata))
	}
	return append(tools, cancelTaskTool(), provideTaskInputTool(), pollTaskStateTool())
}

// toolFor materializes the model-facing tool of one kind of task from its
// metadata. The metadata is plain data, so a kind can be declared in a
// settings file; the provider-shaped tool is derived here, where the
// provider's types live, rather than stored in the shared declaration.
func toolFor(meta common.TaskMetadata) *mcp.Tool {
	return &mcp.Tool{
		Name:        meta.Name,
		Description: meta.Description,
		InputSchema: meta.InputSchema,
	}
}

func cancelTaskTool() *mcp.Tool {
	return &mcp.Tool{
		Name: events.CancelTaskToolName,
		Description: "Ask a running task to stop. The task reports what became of it, " +
			"so a cancelled task may still have done some of its work.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"task_id": map[string]any{
					"type":        "string",
					"description": "The ID of the task to stop, as given in the notes about it.",
				},
				"reason": map[string]any{
					"type":        "string",
					"description": "Why it is being stopped.",
				},
			},
			"required": []any{"task_id"},
		},
	}
}

func provideTaskInputTool() *mcp.Tool {
	return &mcp.Tool{
		Name: events.ProvideTaskInputToolName,
		Description: "Answer a question a running task has asked. Only for a question you have " +
			"been given: a task you expect to ask something has not asked it yet, and a guess " +
			"made ahead of the question is not an answer to it. You may answer the task directly, " +
			"or put the question to the user first and pass their answer on here.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"task_id": map[string]any{
					"type":        "string",
					"description": "The ID of the waiting task, as given in the notes about it.",
				},
				"input": map[string]any{
					"type":        "string",
					"description": "The answer to what the task asked.",
				},
			},
			"required": []any{"task_id", "input"},
		},
	}
}

// pollTaskStateNoUpdates is the fixed result of a model's own call to the
// poll tool. Reports reach the model as synthesized results of this same
// tool, pushed when a task emits them, so there is never anything to poll.
// The text is system-authored, never task-derived: a tool result is the
// channel the model reads as untrusted data, and that property is what the
// pushed reports rely on.
const pollTaskStateNoUpdates = "no updates: task reports are pushed to you on their own as results of " +
	"this tool. There is nothing to poll, so do not call this tool again."

// pollTaskStateTool is the tool pushed task reports are rendered as the
// result of. Calling it returns no updates, by design: the pushes are the
// delivery mechanism, and the description says so before the model ever
// calls it.
func pollTaskStateTool() *mcp.Tool {
	return &mcp.Tool{
		Name: events.PollTaskStateToolName,
		Description: "Check a running task for updates. Task reports are delivered automatically as " +
			"results of this tool, so calling it yourself always returns no updates; do not call it " +
			"again — wait for the next report to arrive on its own.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"task_id": map[string]any{
					"type":        "string",
					"description": "The ID of the task to check, as given in the notes about it.",
				},
			},
		},
	}
}

// Task is one kind of async task: its metadata, how one run is started, and
// the controller that reaches the runs of this kind once they are under way.
type Task struct {
	Metadata common.TaskMetadata

	// Invoke starts one run of the kind, addressed at the runner that holds
	// it. It returns as soon as the work is under way. Cancellation and input
	// for running tasks go through the controller directly, addressed by
	// task address — there is no Task object to get it from. See
	// WithTaskController.
	Invoke func(ctx context.Context, ref common.TaskRef, args any) (*common.TaskLaunch, error)
}

// taskOperation is what a call turns out to be once its name has been looked
// up.
type taskOperation int

const (
	// opTool is an ordinary tool call, handled by the tool registry.
	opTool taskOperation = iota
	// opStart begins a task of the named kind.
	opStart
	// opCancel asks a running task to stop.
	opCancel
	// opProvideInput answers a task that is waiting.
	opProvideInput
	// opPoll is a call to the poll tool: it settles with a fixed no-updates
	// result, since reports are pushed rather than polled.
	opPoll
	// opInterrupt raises an arc-wide interrupt: a configured tool that holds
	// the arc until a human answers.
	opInterrupt
	// opSearchTools is a call to the search_tools tool: it activates deferred
	// tools on the arc, recorded as a DEFERRED_TOOLS_DELTA.
	opSearchTools
	// opRemoveTools is a call to the remove_tools tool: it withdraws activated
	// deferred tools, recorded as DEFERRED_TOOLS_DELTA.
	opRemoveTools
)

// classify says what a call by this name is. A name that is neither a task's
// nor one of the operations is an ordinary tool.
func classify(tasks TaskSet, name string) taskOperation {
	if tasks == nil || len(tasks.All()) == 0 {
		return opTool
	}
	switch name {
	case events.CancelTaskToolName:
		return opCancel
	case events.ProvideTaskInputToolName:
		return opProvideInput
	case events.PollTaskStateToolName:
		return opPoll
	}
	if _, ok := tasks.Get(name); ok {
		return opStart
	}
	return opTool
}

// TaskArgs is what a task start is given: a JSON object shaped by the task
// kind's declared input schema. The agent passes it through opaquely — to the
// log and to the controller — so it stays a map; the hooks see it typed.
type TaskArgs map[string]any

// TaskCancelArgs are the arguments of a cancel call.
type TaskCancelArgs struct {
	TaskID string
	Reason string
}

// TaskInputArgs are the arguments of a call that answers a waiting task.
type TaskInputArgs struct {
	TaskID string
	Input  string
}

// taskArgsOf reads a start's args as the JSON object the task kind's input
// schema shapes. Args that are no object read as nil.
func taskArgsOf(args any) TaskArgs {
	if fields, ok := args.(map[string]any); ok {
		return TaskArgs(fields)
	}
	return nil
}

// taskCancelArgsOf reads a cancel's args. Fields the model left out read as
// empty; the call's own checks report them.
func taskCancelArgsOf(args any) TaskCancelArgs {
	id, _ := stringArg(args, "task_id")
	reason, _ := stringArg(args, "reason")
	return TaskCancelArgs{TaskID: id, Reason: reason}
}

// taskInputArgsOf reads an input call's args, likewise.
func taskInputArgsOf(args any) TaskInputArgs {
	id, _ := stringArg(args, "task_id")
	input, _ := stringArg(args, "input")
	return TaskInputArgs{TaskID: id, Input: input}
}

// lastInputRequest is the question the task last stopped at, or nil for a task
// that never has. A waiting task always has one, since asking is what put it
// in that state.
func lastInputRequest(task *history.AsyncTask) *history.AsyncTaskEvent {
	var last *history.AsyncTaskEvent
	for i := range task.Events {
		if task.Events[i].Type == history.AsyncTaskEventInputRequested {
			last = &task.Events[i]
		}
	}
	return last
}

// launchTasks starts every task of the arc whose launch is not recorded yet:
// an invoke without a launch-result event. One round of the loop launches them in log
// order, then the arc goes back to the model or closes.
func (a AgentLoop) launchTasks(ctx context.Context, state *agentState) error {
	for _, task := range state.history.TasksOfArc(state.arc.ID) {
		if task.LaunchSeq != nil {
			continue
		}
		if err := a.launchTask(ctx, task, state); err != nil {
			return err
		}
		// The arc may have been cancelled or held mid-launch.
		if state.arc.Status() != history.ArcStatusPending {
			return nil
		}
	}
	return nil
}

// launchTask runs one task's launch: the BeforeTaskStart decision, then the
// controller's Start, then the launch-result event recording how the launch went. The
// dispatch is written before Start so a run that stops mid-launch leaves the
// marker, and the launch-result event after Start so it says what became of the work.
func (a AgentLoop) launchTask(ctx context.Context, task *history.AsyncTask, state *agentState) error {
	// A previous run handed this launch off and stopped before recording it.
	// The launch is not retried: whether the task took hold is not known.
	if task.DispatchedSeq != nil {
		return a.recordLaunch(ctx, task, nil, launchOutcome{reason: "a run stopped before it recorded the launch of this task; whether it took hold is not " +
			"known, so check before starting it again"}, state)
	}

	d := a.decideLaunch(ctx, task, state)
	switch {
	case d.hookErr != nil:
		// The hook's error goes to the log's Error field only; the model is
		// never shown a raw error, so the projection renders a generic
		// policy message for a start refused before any runner was reached.
		return a.recordLaunch(ctx, task, nil, launchOutcome{
			reason: fmt.Sprintf("the task policy failed, so the task was not started: %v", d.hookErr),
		}, state)
	case d.block != nil:
		state.logger.WarnContext(ctx, "task start blocked by policy", "task", task.ID, "kind", task.TaskName)
		// The guardrail event names the task by its invoke ID; the
		// launch-result event written beside it settles the task.
		return a.recordLaunch(ctx, task, nil, launchOutcome{reason: d.block.Message}, state,
			&events.Event{
				Typ:           events.GuardrailBlockedEventType,
				CorrelationID: &state.arc.ID,
				Payload:       events.GuardrailBlockedPayload{CausationID: task.ID, Message: d.block.Message},
			})
	case d.ask != nil:
		return a.raiseTaskAsk(ctx, task, d.ask, state)
	case d.result != nil || d.launchResult != nil:
		// Policy settled the start without the task running. A Result fakes
		// the task's outcome and is written verbatim as its ASYNC_TASK_RESULT
		// in the same batch, the way a tool call's Answer becomes its tool
		// result — unless the launch result is an error: then the error alone
		// settles the task and no result is written at all. LaunchResult
		// controls what the launch itself reports: with IsError its text
		// becomes the launch's Error, otherwise it is the launch answer the
		// model is told the start call returned. Set alone, the task result
		// stays empty.
		out := launchOutcome{result: d.result}
		if d.launchResult != nil {
			out.launchResultText = d.launchResult.Text
			if d.launchResult.IsError {
				out.reason = d.launchResult.Text
				out.result = nil
			}
		}
		var extras []*events.Event
		if out.result != nil {
			outcome := events.AsyncTaskOutcomeSuccess
			if out.result.IsError {
				outcome = events.AsyncTaskOutcomeFailed
			}
			extras = append(extras, &events.Event{
				Typ:           events.AsyncTaskResultEventType,
				CorrelationID: &task.ID,
				Payload: events.AsyncTaskResultPayload{
					CausationID:   task.ID,
					Result:        out.result.Result,
					Outcome:       outcome,
					LLMVisibility: events.LLMVisibilityNone,
				},
			})
		}
		return a.recordLaunch(ctx, task, nil, out, state, extras...)
	}

	controller := a.controllerFor(state)
	if controller == nil {
		return a.recordLaunch(ctx, task, nil, launchOutcome{
			reason: "this run has no task controller bound to it, so the task could not be started",
		}, state)
	}
	if _, err := a.persistAndFold(ctx, state, &events.Event{
		Typ:           events.ToolDispatchedEventType,
		CorrelationID: &state.arc.ID,
		Payload:       events.ToolDispatchedPayload{CausationID: task.ID},
	}); err != nil {
		return err
	}

	// The session is filled in by the task source the run was given, which
	// the worker binds to the session it is working; the agent addresses the
	// task by ID alone. Args the decision pass overrode are the ones that run;
	// the log keeps the ones the model asked for.
	args := task.Args
	if d.override != nil {
		args = d.override
	}
	ref := common.TaskRef{ID: task.ID}
	state.logger.DebugContext(ctx, "task launch handed to controller", "task", task.ID, "kind", task.TaskName)
	launch, err := controller.Start(ctx, task.TaskName, ref, args)
	if err != nil {
		state.logger.WarnContext(ctx, "task launch failed", "task", task.ID, "kind", task.TaskName, "error", err)
	}
	out := launchOutcome{launched: err == nil}
	if err != nil {
		out.reason = err.Error()
	}
	if err := a.recordLaunch(ctx, task, launch, out, state); err != nil {
		return err
	}
	// A controller that registers a callback URL for the task does so only
	// now, after the launch result is persisted: the external ref is in the
	// log before the server can be told where to push, so an early push
	// naming the runner's task ID always resolves.
	if launch != nil && out.launched {
		if pr, ok := controller.(pushRegistrar); ok {
			if err := pr.RegisterPush(ctx, common.TaskAddress{ExternalRef: launch.ExternalRef}); err != nil {
				state.logger.WarnContext(ctx, "push registration failed", "task", task.ID, "error", err)
			}
		}
	}
	return nil
}

// pushRegistrar is implemented by task controllers that register a callback
// URL for a launched task (the A2A webhook controller). The loop calls it
// after the launch result is persisted, never before.
type pushRegistrar interface {
	RegisterPush(ctx context.Context, addr common.TaskAddress) error
}

// launchOutcome is what one launch produced: the verdict, and — when the
// launch did not happen — the reason (written to Error only when there is an
// actual error), the policy-supplied result (the launch answer, also written
// verbatim as the task's result), and the text the model is told the start
// call returned when the hook overrode it.
type launchOutcome struct {
	launched         bool
	reason           string
	result           *events.TaskResult
	launchResultText string
}

// recordLaunch writes the one launch-result event a launch produces: the launch
// verdict, the external reference the runner assigned (the task's own ID
// where the runner assigned none), and the runner's raw response. A launch
// that did not happen and carries no result settles the task here:
// ASYNC_TASK_RESULT is for the outcome of work that started, or of a policy
// answer, which rides the launch result as its Result.
func (a AgentLoop) recordLaunch(ctx context.Context, task *history.AsyncTask, launch *common.TaskLaunch, out launchOutcome, state *agentState, extra ...*events.Event) error {
	externalRef := task.ID
	var response any
	if launch != nil {
		if launch.ExternalRef != "" {
			externalRef = launch.ExternalRef
		}
		response = launch.Response
	}
	launchResult := &events.Event{
		Typ:           events.AsyncTaskLaunchResultEventType,
		CorrelationID: &task.ID,
		Payload: events.AsyncTaskLaunchResultPayload{
			CausationID:   task.ID,
			ExternalRef:   externalRef,
			Launched:      out.launched,
			Response:      response,
			Error:         out.reason,
			Result:        out.result,
			LaunchResult:  out.launchResultText,
			LLMVisibility: events.LLMVisibilityNone,
		},
	}
	if _, err := a.persistAndFold(ctx, state, append([]*events.Event{launchResult}, extra...)...); err != nil {
		return err
	}
	switch {
	case out.launched:
		state.logger.InfoContext(ctx, "task launched", "task", task.ID, "kind", task.TaskName, "external_ref", externalRef)
	case out.result != nil && out.reason == "":
		state.logger.InfoContext(ctx, "task start answered by policy, not launched", "task", task.ID, "kind", task.TaskName)
	case out.launchResultText != "":
		state.logger.InfoContext(ctx, "task start launch result set by policy, not launched", "task", task.ID, "kind", task.TaskName)
	default:
		state.logger.InfoContext(ctx, "task not launched", "task", task.ID, "kind", task.TaskName, "reason", out.reason)
	}
	return nil
}

// launchDecision is what the BeforeTaskStart pass over one unlaunched task
// returned.
type launchDecision struct {
	hookErr      error
	block        *BlockRequest
	ask          *AskRequest
	result       *events.TaskResult
	launchResult *LaunchResult
	override     map[string]any
}

// decideLaunch runs BeforeTaskStart over one unlaunched task. A task whose
// start was already asked of a human and answered runs without asking again;
// a rejection refuses the start.
func (a AgentLoop) decideLaunch(ctx context.Context, task *history.AsyncTask, state *agentState) launchDecision {
	if task.Interrupt != nil && task.Interrupt.ResolvedSeq != nil {
		if task.Interrupt.Status == history.InterruptRejected {
			return launchDecision{block: &BlockRequest{Message: "a human refused this task start"}}
		}
		return launchDecision{}
	}
	hook := state.hooks.BeforeTaskStart
	if hook == nil {
		return launchDecision{}
	}
	eff, err := hook(ctx, TaskStartView{
		TaskName: task.TaskName,
		Args:     taskArgsOf(task.Args),
		CallMeta: CallMeta{CallID: task.ID, MessageID: task.MessageID, ArcID: state.arc.ID},
	})
	if err != nil {
		return launchDecision{hookErr: err}
	}
	if err := eff.validate(); err != nil {
		return launchDecision{hookErr: err}
	}
	d := launchDecision{launchResult: eff.LaunchResult}
	switch {
	case eff.Block != nil:
		d.block = eff.Block
	case eff.Ask != nil:
		d.ask = eff.Ask
	case eff.Result != nil:
		d.result = eff.Result
	}
	if eff.Args != nil {
		d.override = map[string]any(*eff.Args)
	}
	return d
}

// raiseTaskAsk holds a task's start for a human: one INTERRUPT causated to the
// task, which the fold hangs off the task and the arc, so the arc reads as
// interrupted until the answer lands. A BeforeInterrupt block or policy
// failure refuses the start instead, recorded as a failed launch.
func (a AgentLoop) raiseTaskAsk(ctx context.Context, task *history.AsyncTask, ask *AskRequest, state *agentState) error {
	req := InterruptRequest{ToolName: task.TaskName, CallID: task.ID, ArcID: state.arc.ID, Reason: ask.Reason, Context: ask.Context}
	changes := InterruptChanges{}
	if hook := state.hooks.BeforeInterrupt; hook != nil {
		c, err := hook(ctx, req)
		if err != nil {
			return a.recordLaunch(ctx, task, nil, launchOutcome{reason: fmt.Sprintf("the interrupt policy failed, so the task was not started: %v", err)}, state)
		}
		changes = c
	}
	if changes.Block != nil {
		return a.recordLaunch(ctx, task, nil, launchOutcome{reason: changes.Block.Message}, state)
	}
	reason, context := req.Reason, req.Context
	if changes.Reason != nil {
		reason = *changes.Reason
	}
	if changes.Context != nil {
		context = *changes.Context
	}
	interrupt := &events.Event{
		ID:            common.NewEventID(),
		Typ:           events.InterruptEventType,
		CorrelationID: &state.arc.ID,
		Payload:       events.InterruptPayload{CausationID: task.ID, Reason: reason, Context: context},
	}
	evs := []*events.Event{interrupt}
	if changes.AutoAnswer != nil {
		answer := *changes.AutoAnswer
		evs = append(evs, &events.Event{
			Typ:           events.InterruptResponseEventType,
			CorrelationID: &state.arc.ID,
			Payload: events.InterruptResponsePayload{
				CausationID: interrupt.ID,
				Response:    answer.Response,
				IsRejected:  answer.IsRejected,
			},
		})
	}
	stored, err := a.persistAndFold(ctx, state, evs...)
	if err != nil {
		return err
	}
	state.logger.InfoContext(ctx, "task start held for a human", "task", task.ID, "interrupt", stored[0].ID)
	notifyInterruptRaised(ctx, state, stored)
	return nil
}

// controllerFor returns the controller a launch or task operation goes
// through: the run's, or — where the agent's task set is itself a source, as
// one built with an option like WithA2A — the agent's own.
func (a AgentLoop) controllerFor(state *agentState) common.TaskController {
	if state.tasks != nil {
		return state.tasks
	}
	return a.taskController
}

// taskActor is the actor a task's events carry: the one whose message opened
// the arc the task started in.
func taskActor(arc *history.Arc) users.Actor {
	if arc.Actor != nil {
		return *arc.Actor
	}
	return users.Actor{}
}

// cancelTask asks a running task to stop. The cancel is written as a CANCEL
// event whose correlation ID is the task ID, which is what settles the task in
// the log, with who cancelled it and when; the runner is then reached through
// the controller. What became of work already under way is the runner's to
// report.
func (a AgentLoop) cancelTask(ctx context.Context, call *history.ToolCall, state *agentState) error {
	if state.tasks == nil {
		return a.noController(ctx, call, state)
	}
	if err := a.recordDispatch(ctx, call, state); err != nil {
		return err
	}

	cargs := taskCancelArgsOf(call.Args)
	task, failure := a.addressedTask(cargs.TaskID, state)
	if failure != "" {
		return a.settleCall(ctx, call, ToolOutcome{Result: failure, IsError: true}, state)
	}
	if task.FinishedSeq != nil {
		return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
			"task %s had already finished (%s), so there was nothing to stop.",
			task.TaskName, task.Status), IsError: true}, state)
	}

	reason := cargs.Reason
	taskID := task.ID
	cancel := &events.Event{
		Typ:           events.CancelEventType,
		CorrelationID: &taskID,
		Actor:         taskActor(state.arc),
		Payload:       events.CancelPayload{TaskID: &taskID},
	}
	if reason != "" {
		cancel.Payload = events.CancelPayload{TaskID: &taskID, Reason: &reason}
	}
	if _, err := a.persistAndFold(ctx, state, cancel); err != nil {
		return err
	}

	addr := common.TaskAddress{ExternalRef: task.ExternalRef}
	if err := cancelAt(ctx, state.tasks, task.TaskName, addr, reason); err != nil {
		return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
			"task %s could not be reached to stop it: %s", task.TaskName, err), IsError: true}, state)
	}

	return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
		"task %s was asked to stop. It reports what became of it, so it may have done some of "+
			"its work already.", task.TaskName)}, state)
}

// provideTaskInput hands a waiting task the answer it asked for. The task is
// given the input before the log is told, so the log cannot claim input the
// task never received.
//
// The INPUT_PROVIDED record is written correlated to the arc the ask opened, so
// the answer is in that arc's own transcript at any cutoff; the fold attaches it
// there and it opens no other arc. The event carries the actor the invoke
// recorded, since the answer is given under that actor.
func (a AgentLoop) provideTaskInput(ctx context.Context, call *history.ToolCall, args any, state *agentState) error {
	if state.tasks == nil {
		return a.noController(ctx, call, state)
	}
	if err := a.recordDispatch(ctx, call, state); err != nil {
		return err
	}

	iargs := taskInputArgsOf(args)
	task, failure := a.addressedTask(iargs.TaskID, state)
	if failure != "" {
		return a.settleCall(ctx, call, ToolOutcome{Result: failure, IsError: true}, state)
	}
	input := iargs.Input
	if input == "" {
		return a.settleCall(ctx, call, ToolOutcome{
			Result: "no input was given to hand to the task", IsError: true}, state)
	}
	// A run reads the log as it stood when the run began, so a question asked
	// since is not here yet and this says so rather than claiming the task is
	// not asking. Answering ahead of the question is the other way in.
	if task.Status != events.TaskStatusWaiting {
		return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
			"task %s has asked nothing you have been given to answer, and reads as %s here. Wait "+
				"to be handed its question rather than answering one you expect it to ask.",
			task.TaskName, task.Status), IsError: true}, state)
	}

	// The answer names the question it answers, so a task that has moved on
	// refuses it rather than taking it for whatever it is waiting on now.
	request := lastInputRequest(task)
	if request == nil {
		return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
			"task %s is waiting, but the log holds no question of its to answer.",
			task.TaskName), IsError: true}, state)
	}

	addr := common.TaskAddress{ExternalRef: task.ExternalRef}
	// A task somebody else answered first refuses this answer, and a task that
	// cannot be reached at all fails the same way. Nothing here tells the two
	// apart, so the text covers both.
	if err := provideInputAt(ctx, state.tasks, task.TaskName, addr, request.ID, input); err != nil {
		return a.settleCall(ctx, call, ToolOutcome{Result: fmt.Sprintf(
			"task %s did not take the input: %s. It may have been answered already, or have "+
				"finished, so read what it says next before answering again.",
			task.TaskName, err), IsError: true}, state)
	}

	// The record lands on the arc the ask opened, which is where the answer
	// belongs: that arc exists, so the event attaches to it and opens no
	// other.
	answerArc := task.CorrelationID
	if task.WaitingArc != nil {
		answerArc = *task.WaitingArc
	}
	provided := &events.Event{
		Typ:           events.AsyncTaskInputProvidedEventType,
		CorrelationID: &answerArc,
		Payload:       events.AsyncTaskInputProvidedPayload{CausationID: task.ID, Message: input},
	}
	if task.Actor != nil {
		provided.Actor = *task.Actor
	}

	// Both events say the same already-settled thing, that the input reached
	// the task, so neither may survive without the other.
	_, err := a.persistAndFold(ctx, state,
		provided,
		callResult(call, ToolOutcome{Result: fmt.Sprintf(
			"task %s was given the input and is running again.", task.TaskName)}, state.arc.ID),
	)
	return err
}

// pollTaskState answers a model's own call of the poll tool. Pushed task
// reports are rendered to the model as synthesized results of this same tool,
// so a call here has nothing new to say and runs nothing: it settles with the
// fixed no-updates text. It needs no controller, since it reaches no task.
func (a AgentLoop) pollTaskState(ctx context.Context, call *history.ToolCall, state *agentState) error {
	if err := a.recordDispatch(ctx, call, state); err != nil {
		return err
	}
	return a.settleCall(ctx, call, ToolOutcome{Result: pollTaskStateNoUpdates}, state)
}

// addressedTask finds the task a call names in the session's task table, or
// says why it could not. The reason is written for the model to act on.
func (a AgentLoop) addressedTask(id string, state *agentState) (*history.AsyncTask, string) {
	if id == "" {
		return nil, "no task id was given"
	}
	if task, ok := state.history.Tasks[id]; ok {
		return task, ""
	}
	// A task outside this session is as absent as one never started.
	return nil, fmt.Sprintf("no task with id %s is part of this conversation", id)
}

// noController settles a task tool call on a run that has no controller
// bound: the tools are offered from the agent's metadata, but only a
// controller can start or reach a task.
func (a AgentLoop) noController(ctx context.Context, call *history.ToolCall, state *agentState) error {
	return a.settleCall(ctx, call, ToolOutcome{
		Result:  "this run has no task controller bound to it, so the task could not be reached",
		IsError: true,
	}, state)
}
