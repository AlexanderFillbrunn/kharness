package agent

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// fakeController records what it was asked to do and answers with whatever it
// was told to. It holds no idea of what is running, which is the point: a
// controller is asked to do things and never asked how a task is doing.
type fakeController struct {
	started      []string
	startedRefs  []common.TaskRef
	cancelled    []common.TaskAddress
	inputs       []string
	requests     []string
	refs         []common.TaskAddress
	failure      error
	startFailure error
	externalRef  string
}

func (c *fakeController) Start(_ context.Context, name string, ref common.TaskRef, _ any) (*common.TaskLaunch, error) {
	if c.startFailure != nil {
		return nil, c.startFailure
	}
	c.started = append(c.started, name)
	c.startedRefs = append(c.startedRefs, ref)
	return &common.TaskLaunch{ExternalRef: c.externalRef}, nil
}

func (c *fakeController) Cancel(_ context.Context, addr common.TaskAddress, _ string) error {
	if c.failure != nil {
		return c.failure
	}
	c.cancelled = append(c.cancelled, addr)
	return nil
}

func (c *fakeController) ProvideInput(_ context.Context, addr common.TaskAddress, requestID, input string) error {
	if c.failure != nil {
		return c.failure
	}
	c.refs = append(c.refs, addr)
	c.requests = append(c.requests, requestID)
	c.inputs = append(c.inputs, input)
	return nil
}

// fakeTaskSource is one fake task source: the kinds it holds, and the
// controller that starts and reaches them.
type fakeTaskSource struct {
	kinds map[string]common.Task
	common.TaskController
}

func (s *fakeTaskSource) All() []common.Task {
	names := make([]string, 0, len(s.kinds))
	for name := range s.kinds {
		names = append(names, name)
	}
	slices.Sort(names)
	all := make([]common.Task, 0, len(names))
	for _, name := range names {
		all = append(all, s.kinds[name])
	}
	return all
}

func (s *fakeTaskSource) Get(name string) (common.Task, bool) {
	meta, ok := s.kinds[name]
	return meta, ok
}

// taskSlice adapts a metadata set to the common.TaskSet WithTasks takes.
func taskSlice(src common.TaskSet) common.TaskSet {
	return common.NewTaskSet(src.All())
}

// registryTasks adapts any task set (registry or source) to the
// common.TaskSet WithTasks takes, with no controller attached.
func registryTasks(r common.TaskSet) common.TaskSet {
	return common.NewTaskSet(r.All())
}

// taskSourceWith returns a source holding one kind of task per name given,
// started and reached through the controller given.
func taskSourceWith(t *testing.T, controller common.TaskController, names ...string) *fakeTaskSource {
	t.Helper()
	kinds := make(map[string]common.Task, len(names))
	for _, name := range names {
		kinds[name] = common.Task{Name: name}
	}
	return &fakeTaskSource{kinds: kinds, TaskController: controller}
}

func toolNames(tools []*Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

// N kinds of task are N+3 tools: one to start each, and one each to stop,
// answer and poll whichever is running. The three are addressed by ID, so
// there is no reason to have one per kind.
func TestASourceOffersOneToolPerTaskPlusThree(t *testing.T) {
	tasks := taskSourceWith(t, &fakeController{}, "auditor", "migrator")

	want := []string{events.StartTaskToolPrefix + "auditor", events.StartTaskToolPrefix + "migrator", events.CancelTaskToolName, events.ProvideTaskInputToolName, events.PollTaskStateToolName}
	if got := toolNames(taskToolSet{registryTasks(tasks)}.All()); !slices.Equal(got, want) {
		t.Errorf("tools = %v, want %v", got, want)
	}
}

// With nothing to start there is nothing to stop or answer, so an empty
// source costs the model no tools at all.
func TestAnEmptySourceOffersNothing(t *testing.T) {
	if tools := (taskToolSet{taskSlice(taskSourceWith(t, &fakeController{}))}).All(); len(tools) != 0 {
		t.Errorf("tools = %v, want none", toolNames(tools))
	}
	if tools := (taskToolSet{nil}).All(); len(tools) != 0 {
		t.Errorf("nil source tools = %v, want none", toolNames(tools))
	}
}

func TestATaskCanTakeTheNameOfTheToolsThatAddressTasks(t *testing.T) {
	// The model-facing launch tool carries the start-task prefix, so a task
	// named like a task-operation tool no longer collides.
	registry := common.NewTaskSetBuilder()
	for _, name := range []string{events.CancelTaskToolName, events.ProvideTaskInputToolName, events.PollTaskStateToolName} {
		if err := registry.Add(common.Task{Name: name}); err != nil {
			t.Fatalf("task under the name %s: %v", name, err)
		}
	}
}

// A source with no controller could start tasks nobody could stop or answer,
// so the agent refuses it.
func TestTasksNeedASource(t *testing.T) {
	_ = &scriptedLLM{replies: nil}
	if _, err := NewAgentLoop(nil, WithTasks(nil, nil)); err == nil {
		t.Fatal("an agent was built with no task source", nil)
	}
}

// The model picks a tool by name and the agent routes by the same name, so one
// name meaning two things is a call that reaches whichever is checked first.
func TestANameCannotBeBothAToolAndATask(t *testing.T) {
	tools := registryWith(t, events.StartTaskToolPrefix+"auditor", nil)
	tasks := taskSourceWith(t, &fakeController{}, "auditor")

	_ = &scriptedLLM{replies: nil}
	_, err := NewAgentLoop(nil, WithTools(regTools(t, tools)), WithTasks(registryTasks(tasks), nil))
	if err == nil {
		t.Fatal("an agent was built with one name registered as both", nil)
	}
}

// The model is given one list, and it holds both what it can call and what it
// can start.
func TestTheModelIsOfferedToolsAndTasksTogether(t *testing.T) {
	tools := registryWith(t, "list_pods", nil)
	tasks := taskSourceWith(t, &fakeController{}, "auditor")

	_ = &scriptedLLM{replies: nil}
	agent, err := NewAgentLoop(nil, WithTools(regTools(t, tools)), WithTasks(registryTasks(tasks), nil))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}

	want := []string{events.CancelTaskToolName, "list_pods", events.PollTaskStateToolName, events.ProvideTaskInputToolName, events.StartTaskToolPrefix + "auditor"}
	top, _ := agent.requestTools(&agentState{history: &history.History{}, arc: &history.Arc{ID: "a"}})
	if got := toolNames(top.All()); !slices.Equal(got, want) {
		t.Errorf("tools = %v, want %v", got, want)
	}
}

// An agent with no tasks offers what it always offered, and every name is an
// ordinary tool's.
// The tool surface comes from the agent's task metadata, but a run with no
// controller cannot start anything: the invoke is recorded, the launch-result event
// records the launch as failed, and no tool call or result is written.
func TestATaskCallOnARunWithoutControllerFails(t *testing.T) {
	tasks := common.NewTaskSetBuilder()
	if err := tasks.Add(common.Task{Name: "auditor", Description: "audits"}); err != nil {
		t.Fatalf("register: %v", err)
	}
	llm := &scriptedLLM{replies: []*LLMResponse{
		toolCallReply("call_1", events.StartTaskToolPrefix+"auditor", map[string]any{"scope": "cluster"}),
		finalReply("cannot"),
	}}
	agent, err := NewAgentLoop(nil, WithTasks(registryTasks(tasks), nil))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}

	persistor := &fakePersistor{next: 1}
	h := userArcHistory(t)
	if err := agent.Run(context.Background(), RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(), Persistor: persistor, History: h, ArcID: testArcID}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if calls := persistedOfType(persistor, events.ToolCallEventType); len(calls) != 0 {
		t.Errorf("persisted %d TOOL_CALL events, want none for a task start", len(calls))
	}
	invokes := persistedOfType(persistor, events.AsyncTaskInvokeEventType)
	if len(invokes) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_INVOKE events, want 1", len(invokes))
	}
	metas := persistedOfType(persistor, events.AsyncTaskLaunchResultEventType)
	if len(metas) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_LAUNCH_RESULT events, want 1", len(metas))
	}
	meta := metas[0].Payload.(events.AsyncTaskLaunchResultPayload)
	if meta.Launched || !strings.Contains(meta.Error, "no task controller") {
		t.Errorf("launch result = %+v, want Launched=false naming the missing controller", meta)
	}
	if results := persistedOfType(persistor, events.AsyncTaskResultEventType); len(results) != 0 {
		t.Errorf("persisted %d ASYNC_TASK_RESULT events, want none for a failed launch", len(results))
	}
}

func TestAnAgentWithoutTasksIsUnchanged(t *testing.T) {
	tools := registryWith(t, "list_pods", nil)
	_ = &scriptedLLM{replies: nil}
	agent, err := NewAgentLoop(nil, WithTools(regTools(t, tools)))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}

	top, _ := agent.requestTools(&agentState{history: &history.History{}, arc: &history.Arc{ID: "a"}})
	if got := toolNames(top.All()); !slices.Equal(got, []string{"list_pods"}) {
		t.Errorf("tools = %v, want the one registered tool", got)
	}
	if classify(agent.tasks, events.CancelTaskToolName) != opTool {
		t.Error("a name that addresses tasks routed somewhere with no tasks to address")
	}
}

func TestClassifyNamesTheOperation(t *testing.T) {
	tasks := taskSourceWith(t, &fakeController{}, "auditor")

	for name, want := range map[string]taskOperation{
		events.StartTaskToolPrefix + "auditor": opStart,
		"auditor":                              opTool,
		events.CancelTaskToolName:              opCancel,
		events.ProvideTaskInputToolName:        opProvideInput,
		events.PollTaskStateToolName:           opPoll,
		"list_pods":                            opTool,
	} {
		if got := classify(taskSlice(tasks), name); got != want {
			t.Errorf("classify(%s) = %v, want %v", name, got, want)
		}
	}
}

var errUnreachable = errors.New("the runner is not answering")

// taskConversation is a log in which an arc started a task and a later arc is
// about to address it: the shape every cancel and every answer arrives in,
// since the task's own arc has already had its turn.
//
// waiting says whether the task stopped to ask for something.
func taskConversation(t *testing.T, waiting bool) *history.History {
	t.Helper()
	first, second := testArcID, "arc-2"
	taskID := "task-1"
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	at := time.Unix(0, 0)

	log := []*events.Event{
		{ID: first, Seq: 0, Timestamp: at, Typ: events.UserMessageEventType, CorrelationID: &first, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor}},
		{ID: "msg-1", Seq: 1, Timestamp: at, Typ: events.AssistantMessageEventType, CorrelationID: &first,
			Payload: events.AssistantMessagePayload{ModelID: "gpt-5", Content: "starting the audit"}},
		{ID: taskID, Seq: 2, Timestamp: at, Typ: events.AsyncTaskInvokeEventType, CorrelationID: &first, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor}},
		// The launch, as recordLaunch writes it: the runner took our ID, so
		// the external ref falls back to it.
		{ID: "launch-1", Seq: 3, Timestamp: at, Typ: events.AsyncTaskLaunchResultEventType, CorrelationID: &taskID, Actor: actor,
			Payload: events.AsyncTaskLaunchResultPayload{CausationID: taskID, ExternalRef: taskID, Launched: true, LLMVisibility: events.LLMVisibilityNone}},
	}
	if waiting {
		// An ask is always AsMessage, so it opens an arc of its own, which is
		// where the answer is later recorded.
		askArc := "arc-ask"
		log = append(log, &events.Event{ID: "ask-1", Seq: 4, Timestamp: at, Typ: events.AsyncTaskInputRequestedEventType, CorrelationID: &askArc, Actor: actor,
			Payload: events.AsyncTaskInputRequestedPayload{CausationID: taskID, Message: "which namespace?", LLMVisibility: events.LLMVisibilityAsMessage}})
	}
	log = append(log, &events.Event{ID: second, Seq: 5, Timestamp: at, Typ: events.UserMessageEventType, CorrelationID: &second, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("kube-system"), Actor: actor}})

	h, err := history.Replay(log)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return h
}

// runCallInArc drives one turn of the named arc in which the model makes the
// given call, then says it is done.
func runCallInArc(t *testing.T, h *history.History, arcID string, tasks *fakeTaskSource, call LLMToolCall) *fakePersistor {
	t.Helper()
	return runCallInArcWithHooks(t, h, arcID, tasks, call, Hooks{})
}

func runCallInArcWithHooks(t *testing.T, h *history.History, arcID string, tasks *fakeTaskSource, call LLMToolCall, hooks Hooks) *fakePersistor {
	t.Helper()
	persistor := &fakePersistor{next: 10}
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", ToolCalls: []LLMToolCall{call}}, {ModelID: "gpt-5", Content: "done"}}}
	agent, err := NewAgentLoop(nil, WithTasks(registryTasks(tasks), nil), WithHooks(hooks))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	// The worker hands the run the controller bound to the work item's
	// session, so the controller sees full refs even though the agent only
	// names the task ID.
	runOpts := RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(),
		Persistor: persistor, History: h, ArcID: arcID,
		Controller: common.InSession(testSessionID, tasks),
	}
	if err := agent.Run(context.Background(), runOpts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return persistor
}

// lastCallIn returns the last tool call the named arc requested.
func lastCallIn(t *testing.T, h *history.History, arcID string) *history.ToolCall {
	t.Helper()
	for _, arc := range h.Arcs {
		if arc.ID != arcID {
			continue
		}
		for _, response := range slices.Backward(arc.Responses) {
			if len(response.ToolCalls) > 0 {
				return response.ToolCalls[len(response.ToolCalls)-1]
			}
		}
	}
	t.Fatalf("no tool call in arc %s", arcID)
	return nil
}

func resultText(t *testing.T, call *history.ToolCall) string {
	t.Helper()
	text, ok := call.Result.(string)
	if !ok {
		t.Fatalf("result = %#v, want text", call.Result)
	}
	return text
}

// projectedTaskResult returns the tool result the projection synthesizes for
// a task's start — the call and result the model saw for it, since the log
// holds no tool-call events for a start.
func projectedTaskResult(t *testing.T, h *history.History, arcID, taskID string) history.ModelToolMessage {
	t.Helper()
	transcript, err := h.Project(arcID, history.DefaultModes())
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	for _, m := range transcript.Messages {
		if tm, ok := m.(history.ModelToolMessage); ok && tm.ToolCallID == taskID {
			return tm
		}
	}
	t.Fatalf("no tool result for task %s in the projection of %s", taskID, arcID)
	return history.ModelToolMessage{}
}

// The invocation is written before the task is started, because the record is
// what names the task and that name is what the task reports back under.
func TestStartingATaskNamesItBeforeItRuns(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")

	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, tasks, LLMToolCall{
		VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor", Args: map[string]any{"namespace": "kube-system"}})

	if len(controller.startedRefs) != 1 {
		t.Fatalf("started %d tasks, want the one", len(controller.startedRefs))
	}
	started := controller.startedRefs[0]

	want := "ASSISTANT_MESSAGE, ASYNC_TASK_INVOKE, TOOL_DISPATCHED, ASYNC_TASK_LAUNCH_RESULT, ASSISTANT_MESSAGE, ARC_CLOSED"
	if got := typesOf(persistor.persisted); got != want {
		t.Fatalf("wrote %s, want %s", got, want)
	}

	task := h.Tasks[started.ID]
	if task == nil {
		t.Fatalf("no task %q in the session's task table", started.ID)
	}
	if started.SessionID != testSessionID {
		t.Errorf("ref = %#v, want it to name the session, not an arc", started)
	}
	// The invoke records the actor that started the task, and the task table
	// carries it forward for every event the task later emits.
	if task.Actor == nil || task.Actor.UserID != "alice" {
		t.Errorf("task actor = %v, want alice, whose message opened the arc", task.Actor)
	}
	for _, ev := range persistor.persisted {
		if ev.Typ == events.AsyncTaskInvokeEventType && ev.Actor.UserID != "alice" {
			t.Errorf("invoke event actor = %v, want alice", ev.Actor)
		}
	}

	// The model is told the id in the synthesized start result, because it is
	// the only way it can answer the task or stop it later.
	if text := events.PartsText(projectedTaskResult(t, h, testArcID, task.ID).Parts); !strings.Contains(text, task.ID) {
		t.Errorf("projected start result = %q, want it to carry the task id", text)
	}
}

// A task start round-trips as a call: the model's tool call is logged as the
// task's invoke, and the projection renders the invoke back as the same call —
// same name and args, under the invoke's ID — answered by the synthesized
// start result.
func TestTaskStartProjectsAsTheOriginalCall(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "deploy_task")

	call := LLMToolCall{
		VendorID: "call_1",
		ToolName: events.StartTaskToolPrefix + "deploy_task",
		Args:     map[string]any{"env": "prod", "region": "eu"},
	}
	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, tasks, call)

	// call -> event: the invoke carries the request under a minted ID.
	invokes := persistedOfType(persistor, events.AsyncTaskInvokeEventType)
	if len(invokes) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_INVOKE events, want 1", len(invokes))
	}
	invoke := invokes[0]
	pl := invoke.Payload.(events.AsyncTaskInvokePayload)
	if pl.TaskName != "deploy_task" || !reflect.DeepEqual(pl.Args, call.Args) {
		t.Fatalf("invoke = %q %#v, want the kind %q and the call's args", pl.TaskName, pl.Args, "deploy_task")
	}

	// event -> project -> call: the transcript's assistant message carries the
	// call the invoke stands for.
	transcript, err := h.Project(testArcID, history.DefaultModes())
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	var projected *history.ModelToolCall
	for _, m := range transcript.Messages {
		am, ok := m.(history.ModelAssistantMessage)
		if !ok {
			continue
		}
		for i := range am.ToolCalls {
			if am.ToolCalls[i].ID == invoke.ID {
				projected = &am.ToolCalls[i]
			}
		}
	}
	if projected == nil {
		t.Fatalf("no projected call with the invoke's ID %q in the transcript", invoke.ID)
	}
	if projected.Name != call.ToolName || !reflect.DeepEqual(projected.Args, call.Args) {
		t.Errorf("projected call = %+v, want name %q args %#v: the calls must match", *projected, call.ToolName, call.Args)
	}

	// The synthesized start result answers that same call.
	if result := projectedTaskResult(t, h, testArcID, invoke.ID); result.ToolCallID != projected.ID {
		t.Errorf("projected result answers call %q, want %q", result.ToolCallID, projected.ID)
	}
}

// The invoke stamps the kind's trail caps, so the fold carries them on the
// task record and every reader of the history sees them without the agent.
func TestTheInvokeCarriesTheKindsTrailCaps(t *testing.T) {
	controller := &fakeController{}
	tasks := &fakeTaskSource{
		kinds: map[string]common.Task{"auditor": {
			Name: "auditor", InResultTrail: 3, InResultTrailChars: 200, InResultTrailHeader: true,
		}},
		TaskController: controller,
	}

	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, tasks, LLMToolCall{
		VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor", Args: map[string]any{"namespace": "kube-system"}})

	invokes := persistedOfType(persistor, events.AsyncTaskInvokeEventType)
	if len(invokes) != 1 {
		t.Fatalf("wrote %d invokes, want one", len(invokes))
	}
	pl, ok := invokes[0].Payload.(events.AsyncTaskInvokePayload)
	if !ok {
		t.Fatalf("invoke payload = %#v, want AsyncTaskInvokePayload", invokes[0].Payload)
	}
	if pl.InResultTrail != 3 || pl.InResultTrailChars != 200 || !pl.InResultTrailHeader {
		t.Errorf("invoke trail settings = %d/%d/%v, want 3/200/true from the kind's declaration", pl.InResultTrail, pl.InResultTrailChars, pl.InResultTrailHeader)
	}
	for _, task := range h.Tasks {
		if task.InResultTrail != 3 || task.InResultTrailChars != 200 || !task.InResultTrailHeader {
			t.Errorf("task trail settings = %d/%d/%v, want 3/200/true folded from the invoke", task.InResultTrail, task.InResultTrailChars, task.InResultTrailHeader)
		}
	}
}

// The start result tells the model both ways to answer a task's question:
// directly through the input tool, or by putting the question to the user
// first and then passing the answer on.
func TestTheStartResultOffersBothWaysToAnswerAnAsk(t *testing.T) {
	tasks := taskSourceWith(t, &fakeController{}, "auditor")
	h := userArcHistory(t)
	runCallInArc(t, h, testArcID, tasks, LLMToolCall{VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor"})

	task := h.TasksInOrder()[0]
	text := events.PartsText(projectedTaskResult(t, h, testArcID, task.ID).Parts)
	for _, want := range []string{"put the question to the user first", events.ProvideTaskInputToolName, events.CancelTaskToolName} {
		if !strings.Contains(text, want) {
			t.Errorf("start result = %q, want it to mention %q", text, want)
		}
	}
}

// AC3: a running task does not hold its arc open. The arc closes on the last
// response that requested no tool calls, while the task runs on as an object
// of the session.
func TestAStartedTaskDoesNotHoldTheArcOpen(t *testing.T) {
	tasks := taskSourceWith(t, &fakeController{}, "auditor")
	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, tasks, LLMToolCall{VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor"})

	if status := h.Arcs[0].Status(); status != history.ArcStatusDone {
		t.Errorf("arc is %s, want it closed while its task runs on", status)
	}
	if got := typesOf(persistor.persisted); !strings.Contains(got, "ARC_CLOSED") {
		t.Errorf("wrote %s, want the close (KX) recorded", got)
	}
	tasks2 := h.TasksInOrder()
	if len(tasks2) != 1 || tasks2[0].Status != events.TaskStatusPending {
		t.Errorf("tasks = %+v, want the one started task still pending", tasks2)
	}
}

// A launch that fails may still have taken hold, so the task is settled and the
// text says the effect is unknown rather than claiming nothing happened.
func TestATaskThatCouldNotBeStartedIsSettledAsUnknown(t *testing.T) {
	tasks := taskSourceWith(t, &fakeController{startFailure: errUnreachable}, "auditor")
	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, tasks, LLMToolCall{VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor"})

	want := "ASSISTANT_MESSAGE, ASYNC_TASK_INVOKE, TOOL_DISPATCHED, ASYNC_TASK_LAUNCH_RESULT, ASSISTANT_MESSAGE, ARC_CLOSED"
	if got := typesOf(persistor.persisted); got != want {
		t.Fatalf("wrote %s, want %s", got, want)
	}
	if results := persistedOfType(persistor, events.AsyncTaskResultEventType); len(results) != 0 {
		t.Errorf("persisted %d ASYNC_TASK_RESULT events, want none: a failed launch is settled by its launch-result event", len(results))
	}
	task := h.TasksInOrder()[0]
	if task.Status != events.TaskStatusFailed {
		t.Errorf("task is %s, want it settled as failed by the launch-result event", task.Status)
	}
	if text := events.PartsText(projectedTaskResult(t, h, testArcID, task.ID).Parts); !strings.Contains(text, "not known") {
		t.Errorf("projected start result = %q, want it to say the effect is unknown", text)
	}
}

// The poll tool exists so pushed task reports can render as its results; a
// model that calls it itself gets the fixed no-updates text and nothing runs.
// No controller is needed, since no task is reached.
func TestPollingTaskStateSettlesWithNoUpdates(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, false)

	persistor := runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.PollTaskStateToolName,
		Args: map[string]any{"task_id": "task-1"}})

	want := "ASSISTANT_MESSAGE, TOOL_CALL, TOOL_DISPATCHED, TOOL_RESULT, ASSISTANT_MESSAGE, ARC_CLOSED"
	if got := typesOf(persistor.persisted); got != want {
		t.Fatalf("wrote %s, want %s", got, want)
	}
	results := persistedOfType(persistor, events.ToolResultEventType)
	if len(results) != 1 {
		t.Fatalf("persisted %d TOOL_RESULT events, want 1", len(results))
	}
	payload, ok := results[0].Payload.(events.ToolResultPayload)
	if !ok {
		t.Fatalf("tool result payload = %#v", results[0].Payload)
	}
	if payload.IsError {
		t.Error("the poll settled as an error, want a plain result")
	}
	if payload.Result != pollTaskStateNoUpdates {
		t.Errorf("poll result = %q, want %q", payload.Result, pollTaskStateNoUpdates)
	}
}

// A cancel naming a task is written as a CANCEL event whose correlation is the
// task ID — which is what settles the task in the log, with who and when — and
// then reaches the runner through the controller. What became of work already
// under way is the runner's to report.
func TestCancellingATaskWritesACancelAgainstTheTask(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, false)

	persistor := runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.CancelTaskToolName,
		Args: map[string]any{"task_id": "task-1", "reason": "no longer needed"}})

	want := "ASSISTANT_MESSAGE, TOOL_CALL, TOOL_DISPATCHED, CANCEL, TOOL_RESULT, ASSISTANT_MESSAGE, ARC_CLOSED"
	if got := typesOf(persistor.persisted); got != want {
		t.Fatalf("wrote %s, want %s", got, want)
	}
	if len(controller.cancelled) != 1 || controller.cancelled[0].ExternalRef != "task-1" {
		t.Fatalf("cancelled = %#v, want the one task's external ref", controller.cancelled)
	}
	if got := controller.cancelled[0].SessionID; got != testSessionID {
		t.Errorf("cancelled session = %q, want %q", got, testSessionID)
	}

	// The CANCEL correlates to the task and names it in the payload, and the
	// fold settles the task from it — actor and seq included.
	cancel := persistor.persisted[3]
	if cancel.Typ != events.CancelEventType || cancel.CorrelationID == nil || *cancel.CorrelationID != "task-1" {
		t.Fatalf("cancel event = %+v, want correlation task-1", cancel)
	}
	if payload, ok := cancel.Payload.(events.CancelPayload); !ok || payload.TaskID == nil || *payload.TaskID != "task-1" {
		t.Errorf("cancel payload = %#v, want TaskID task-1", cancel.Payload)
	}
	if cancel.Actor.UserID != "alice" {
		t.Errorf("cancel actor = %v, want the arc's actor", cancel.Actor)
	}
	task := h.Tasks["task-1"]
	if task == nil || task.Status != events.TaskStatusCancelled {
		t.Fatalf("task = %+v, want it settled cancelled", task)
	}
	if task.CancelledBy == nil || task.CancelledBy.UserID != "alice" {
		t.Errorf("cancelled by %v, want alice", task.CancelledBy)
	}
	if task.FinishedSeq == nil || *task.FinishedSeq != cancel.Seq {
		t.Errorf("finished seq = %v, want the cancel's seq %d", task.FinishedSeq, cancel.Seq)
	}
}

// Input reaches the task before the log says it did, and the record lands on
// the arc the task's question opened rather than the one the call was made in —
// that arc is the one waiting on the answer, and the cutoff includes the record
// there at any point.
func TestInputIsGivenToTheTaskBeforeItIsRecorded(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, true)

	persistor := runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.ProvideTaskInputToolName,
		Args: map[string]any{"task_id": "task-1", "input": "kube-system"}})

	want := "ASSISTANT_MESSAGE, TOOL_CALL, TOOL_DISPATCHED, ASYNC_TASK_INPUT_PROVIDED, TOOL_RESULT, ASSISTANT_MESSAGE, ARC_CLOSED"
	if got := typesOf(persistor.persisted); got != want {
		t.Fatalf("wrote %s, want %s", got, want)
	}
	if len(controller.inputs) != 1 || controller.inputs[0] != "kube-system" {
		t.Fatalf("inputs = %#v, want the one answer", controller.inputs)
	}
	// The answer names the question, so a task that has moved on can refuse it.
	if len(controller.requests) != 1 || controller.requests[0] != "ask-1" {
		t.Errorf("requests = %#v, want the question the task is stopped at", controller.requests)
	}

	recorded := persistor.persisted[3]
	if recorded.CorrelationID == nil || *recorded.CorrelationID != "arc-ask" {
		t.Errorf("the record landed on %v, want the arc the ask opened", recorded.CorrelationID)
	}
	// The answer is given under the actor the invoke recorded.
	if recorded.Actor.UserID != "alice" {
		t.Errorf("record actor = %v, want the task's actor alice", recorded.Actor)
	}
	if status := h.Tasks["task-1"].Status; status != events.TaskStatusPending {
		t.Errorf("task is %s, want it running again", status)
	}
}

// A controller that could not reach the task must not leave the log saying the
// input arrived: the task would be waiting on an answer everyone believes it
// has.
func TestInputThatNeverReachedTheTaskIsNotRecorded(t *testing.T) {
	controller := &fakeController{failure: errUnreachable}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, true)

	persistor := runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.ProvideTaskInputToolName,
		Args: map[string]any{"task_id": "task-1", "input": "kube-system"}})

	if got := typesOf(persistor.persisted); strings.Contains(got, "ASYNC_TASK_INPUT_PROVIDED") {
		t.Fatalf("wrote %s, want no record of input the task never got", got)
	}
	if status := h.Tasks["task-1"].Status; status != events.TaskStatusWaiting {
		t.Errorf("task is %s, want it still waiting", status)
	}
	if text := resultText(t, lastCallIn(t, h, "arc-2")); !strings.Contains(text, "did not take the input") {
		t.Errorf("result = %q, want it to say the input did not land", text)
	}
}

// A call naming a task this conversation cannot see is answered rather than
// failing the run. The model made a mistake it can correct.
func TestAnsweringAnUnknownTaskIsAnErrorTheModelCanRead(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, true)

	runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.ProvideTaskInputToolName,
		Args: map[string]any{"task_id": "made-up", "input": "kube-system"}})

	call := lastCallIn(t, h, "arc-2")
	if call.Status != history.ToolCallStatusFailed {
		t.Errorf("call is %s, want it settled as failed", call.Status)
	}
	if text := resultText(t, call); !strings.Contains(text, "made-up") {
		t.Errorf("result = %q, want it to name the task that was not found", text)
	}
	if len(controller.inputs) != 0 {
		t.Errorf("inputs = %#v, want the controller left alone", controller.inputs)
	}
}

// A question the run has not been given is one it cannot answer, whether the
// task has yet to ask it or asked it after this run read the log.
func TestAnsweringATaskThatIsNotWaitingIsRefused(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, false)

	runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.ProvideTaskInputToolName,
		Args: map[string]any{"task_id": "task-1", "input": "kube-system"}})

	if text := resultText(t, lastCallIn(t, h, "arc-2")); !strings.Contains(text, "asked nothing you have been given") {
		t.Errorf("result = %q, want it to say there was no question to answer", text)
	}
	if len(controller.inputs) != 0 {
		t.Errorf("inputs = %#v, want the controller left alone", controller.inputs)
	}
}

// Stopping something that already stopped is not a stop, and saying so as an
// error is what stops the model reporting that it cancelled the work.
func TestCancellingAFinishedTaskSaysSo(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, false)
	settleTask(t, h, "task-1")

	runCallInArc(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.CancelTaskToolName, Args: map[string]any{"task_id": "task-1"}})

	call := lastCallIn(t, h, "arc-2")
	if call.Status != history.ToolCallStatusFailed {
		t.Errorf("call is %s, want it settled as failed", call.Status)
	}
	if text := resultText(t, call); !strings.Contains(text, "nothing to stop") {
		t.Errorf("result = %q, want it to say there was nothing to stop", text)
	}
	if len(controller.cancelled) != 0 {
		t.Errorf("cancelled = %#v, want the controller left alone", controller.cancelled)
	}
}

// settleTask folds a completion into a history that is already built.
func settleTask(t *testing.T, h *history.History, taskID string) {
	t.Helper()
	ev := &events.Event{
		ID: "result-" + taskID, Seq: 6, Timestamp: time.Unix(0, 0),
		Typ: events.AsyncTaskResultEventType, CorrelationID: ptr(taskID),
		Payload: events.AsyncTaskResultPayload{
			CausationID: taskID, Result: "14 findings", Outcome: events.AsyncTaskOutcomeSuccess,
			LLMVisibility: events.LLMVisibilityNone},
	}
	if err := h.Update(ev, history.FoldStateFromHistory(h)); err != nil {
		t.Fatalf("fold: %v", err)
	}
}

// The launch-result event carries the runner's own ID when it assigned one, so a
// callback naming it can be routed to the task; where the runner assigned
// none, the field falls back to the task ID the caller sent.
func TestTaskMetaCarriesTheRunnersExternalRef(t *testing.T) {
	withRef := &fakeController{externalRef: "srv-42"}
	h := userArcHistory(t)
	persistor := runCallInArc(t, h, testArcID, taskSourceWith(t, withRef, "auditor"), LLMToolCall{VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor"})
	metas := persistedOfType(persistor, events.AsyncTaskLaunchResultEventType)
	if len(metas) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_LAUNCH_RESULT events, want 1", len(metas))
	}
	meta := metas[0].Payload.(events.AsyncTaskLaunchResultPayload)
	if !meta.Launched || meta.ExternalRef != "srv-42" {
		t.Errorf("launch result = %+v, want Launched with the runner's external ref srv-42", meta)
	}
	if task := h.TasksInOrder()[0]; task.ExternalRef != "srv-42" {
		t.Errorf("folded external ref = %q, want srv-42", task.ExternalRef)
	}

	withoutRef := &fakeController{}
	h2 := userArcHistory(t)
	persistor2 := runCallInArc(t, h2, testArcID, taskSourceWith(t, withoutRef, "auditor"), LLMToolCall{VendorID: "call_1", ToolName: events.StartTaskToolPrefix + "auditor"})
	meta2 := persistedOfType(persistor2, events.AsyncTaskLaunchResultEventType)[0].Payload.(events.AsyncTaskLaunchResultPayload)
	invokes := persistedOfType(persistor2, events.AsyncTaskInvokeEventType)
	if meta2.ExternalRef != invokes[0].ID {
		t.Errorf("meta external ref = %q, want the task id %q as the fallback", meta2.ExternalRef, invokes[0].ID)
	}
}

// A launch a stopped run handed to the controller but never recorded is not
// retried on re-entry: whether it took hold is not known, so the run settles
// it as failed in the launch-result event and does not call Start again.
func TestAHandedOffLaunchIsNotRetried(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")

	h := userArcHistory(t)
	persistor := &fakePersistor{next: 10}
	arc := testArcID
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	seed := []*events.Event{
		{SessionID: testSessionID, ID: "msg-1", Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "gpt-5", Content: "starting"}},
		{SessionID: testSessionID, ID: "task-1", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", MessageID: "msg-1", Actor: actor}},
		{SessionID: testSessionID, ID: "disp-1", Typ: events.ToolDispatchedEventType, CorrelationID: &arc,
			Payload: events.ToolDispatchedPayload{CausationID: "task-1"}},
	}
	stored, err := persistor.Persist(context.Background(), seed...)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	for _, ev := range stored {
		if err := h.Update(ev, history.FoldStateFromHistory(h)); err != nil {
			t.Fatalf("fold: %v", err)
		}
	}

	llm := &scriptedLLM{replies: []*LLMResponse{finalReply("noted")}}
	agent, err := NewAgentLoop(nil, WithTasks(registryTasks(tasks), nil))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	if err := agent.Run(context.Background(), RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(), Persistor: persistor, History: h, ArcID: arc, Controller: common.InSession(testSessionID, tasks)}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(controller.started) != 0 {
		t.Errorf("started tasks = %v, want none: the launch was handed off already", controller.started)
	}
	metas := persistedOfType(persistor, events.AsyncTaskLaunchResultEventType)
	if len(metas) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_LAUNCH_RESULT events, want 1", len(metas))
	}
	meta := metas[0].Payload.(events.AsyncTaskLaunchResultPayload)
	if meta.Launched || meta.CausationID != "task-1" || !strings.Contains(meta.Error, "not known") {
		t.Errorf("launch result = %+v, want Launched=false saying the outcome is not known", meta)
	}
	if task := h.Tasks["task-1"]; task == nil || task.Status != events.TaskStatusFailed {
		t.Errorf("task = %+v, want it settled failed by the launch-result event", task)
	}
}

// A BeforeTaskInput hook that blocks settles the call as blocked without the
// task ever receiving input: no ASYNC_TASK_INPUT_PROVIDED is written and the
// controller is never called, because a faked answer would leave the task
// waiting forever while the model believes it was answered.
func TestBlockedTaskInputNeverReachesTheTask(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, true)

	persistor := runCallInArcWithHooks(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.ProvideTaskInputToolName,
		Args: map[string]any{"task_id": "task-1", "input": "kube-system"},
	}, Hooks{
		BeforeTaskInput: func(context.Context, TaskInputView) (TaskInputEffects, error) {
			return InputBlock("policy: no answering tasks"), nil
		},
	})

	if got := typesOf(persistor.persisted); strings.Contains(got, "ASYNC_TASK_INPUT_PROVIDED") {
		t.Fatalf("wrote %s, want no record of input the task never got", got)
	}
	if len(controller.inputs) != 0 {
		t.Fatalf("inputs = %#v, want none: the task never got the answer", controller.inputs)
	}
	if status := h.Tasks["task-1"].Status; status != events.TaskStatusWaiting {
		t.Errorf("task is %s, want it still waiting", status)
	}
	if text := resultText(t, lastCallIn(t, h, "arc-2")); !strings.Contains(text, "policy: no answering tasks") {
		t.Errorf("result = %q, want the block message as the call's result", text)
	}
}

// A BeforeTaskCancel hook that blocks settles the call as blocked without a
// CANCEL record and without the controller being told to stop anything.
func TestBlockedTaskCancelNeverReachesTheController(t *testing.T) {
	controller := &fakeController{}
	tasks := taskSourceWith(t, controller, "auditor")
	h := taskConversation(t, false)

	persistor := runCallInArcWithHooks(t, h, "arc-2", tasks, LLMToolCall{
		VendorID: "call_2", ToolName: events.CancelTaskToolName,
		Args: map[string]any{"task_id": "task-1", "reason": "no longer needed"},
	}, Hooks{
		BeforeTaskCancel: func(context.Context, TaskCancelView) (TaskCancelEffects, error) {
			return CancelBlock("policy: never cancel"), nil
		},
	})

	if got := typesOf(persistor.persisted); strings.Contains(got, "CANCEL") {
		t.Fatalf("wrote %s, want no CANCEL record", got)
	}
	if len(controller.cancelled) != 0 {
		t.Fatalf("cancelled = %#v, want none", controller.cancelled)
	}
	if status := h.Tasks["task-1"].Status; status != events.TaskStatusPending {
		t.Errorf("task is %s, want it still running", status)
	}
}

// CombineTaskSources pairs the combined set with the composite controller:
// every offered kind starts through the controller of its prefix.
func TestCombineTaskSourcesPairsSetWithCompositeController(t *testing.T) {
	ctlA := &fakeController{}
	ctlB := &fakeController{}
	srcA := TaskSourceResult{Prefix: "a", Tasks: taskSlice(taskSourceWith(t, ctlA, "a/ta")), Controller: ctlA}
	srcB := TaskSourceResult{Prefix: "b", Tasks: taskSlice(taskSourceWith(t, ctlB, "b/tb")), Controller: ctlB}

	set, c, err := CombineTaskSources(srcA, srcB)
	if err != nil {
		t.Fatalf("CombineTaskSources: %v", err)
	}
	if set == nil || c == nil {
		t.Fatal("CombineTaskSources returned nil pair")
	}
	if _, ok := set.Get("a/ta"); !ok {
		t.Error("a/ta not offered")
	}
	if _, ok := set.Get("b/tb"); !ok {
		t.Error("b/tb not offered")
	}
	ref := common.TaskRef{SessionID: "s", ID: "t1"}
	if _, err := c.Start(context.Background(), "b/tb", ref, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(ctlA.started) != 0 || len(ctlB.started) != 1 {
		t.Errorf("started a=%v b=%v, want only b's controller to start b/tb", ctlA.started, ctlB.started)
	}
}

// Slash-containing source names are allowed: the composite matches the
// longest registered prefix. But two (source, name) pairs that produce the
// same full name collide and fail the build.
func TestSlashySourceNamesAndAmbiguousFullNames(t *testing.T) {
	srcA := TaskSourceResult{Prefix: "a", Tasks: taskSlice(taskSourceWith(t, &fakeController{}, "a/b/c")), Controller: &fakeController{}}
	srcAB := TaskSourceResult{Prefix: "a/b", Tasks: taskSlice(taskSourceWith(t, &fakeController{}, "a/b/c")), Controller: &fakeController{}}
	if _, _, err := CombineTaskSources(srcA, srcAB); err == nil {
		t.Error("the ambiguous full name a/b/c was accepted")
	}
	set, c, err := CombineTaskSources(srcA)
	if err != nil || set == nil || c == nil {
		t.Fatalf("CombineTaskSources single source: %v", err)
	}
	if _, err := NewAgentLoop(nil, WithTasks(set, c)); err != nil {
		t.Errorf("NewAgentLoop: %v", err)
	}
}

// Only one set may carry a controller: composing several sources happens
// beforehand with CombineTaskSources, a second controller is refused.
func TestWithTasksRefusesSecondController(t *testing.T) {
	ctlA := &fakeController{}
	ctlB := &fakeController{}
	_, err := NewAgentLoop(nil,
		WithTasks(taskSlice(taskSourceWith(t, ctlA, "a/ta")), ctlA),
		WithTasks(taskSlice(taskSourceWith(t, ctlB, "b/tb")), ctlB),
	)
	if err == nil {
		t.Error("a second task controller was accepted")
	}
}

func TestOverlongNamesAreDroppedWithAWarning(t *testing.T) {
	// Names come from remote sources we don't control, so an overlong one is
	// dropped, not a build failure.
	long := strings.Repeat("x", common.MaxToolNameLen+1)
	tasks := taskSourceWith(t, &fakeController{}, long, "auditor")
	tools := NewToolRegistry()
	if err := tools.RegisterTool(&mcp.Tool{Name: long}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := tools.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	_ = &scriptedLLM{replies: nil}
	agent, err := NewAgentLoop(nil, WithTools(regTools(t, tools)), WithTasks(registryTasks(tasks), nil))
	if err != nil {
		t.Fatalf("NewAgentLoop with an overlong name: %v", err)
	}
	if _, ok := agent.getTool(long); ok {
		t.Error("the overlong tool is still offered")
	}
	if _, ok := agent.getTool("list_pods"); !ok {
		t.Error("the in-limit tool was dropped too")
	}
	if _, ok := agent.getTask(long); ok {
		t.Error("the overlong task kind is still offered")
	}
	if _, ok := agent.getTask("auditor"); !ok {
		t.Error("the in-limit task kind was dropped too")
	}
}
