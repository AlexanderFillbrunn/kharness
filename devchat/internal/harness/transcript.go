package harness

import (
	"encoding/json"
	"fmt"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file turns a run into something renderable, and nothing here draws. The
// transcript is fed from two directions, text as the model streams it and
// events as the agent records them, and the events are authoritative.

type blockKind int

const (
	blockUser blockKind = iota
	blockAssistant
	blockTool
	blockError
	// blockNote is the harness speaking, rather than anyone in the
	// conversation. Nothing in a note reaches the model.
	blockNote
	// blockTask is an async task: what it is, and the last thing it said.
	blockTask
	// blockSummary is a compaction's summary: what the model is told in place
	// of everything below the watermark.
	blockSummary
	// blockQuestions is a pending interrupt whose context carries questions:
	// a form the user answers in the chat.
	blockQuestions
)

// toolState is how a call is doing, which is not its recorded status: a call
// the tool is still working on has no status yet, and that is the state a
// reader most wants to see.
type toolState string

const (
	toolQueued  toolState = "queued"
	toolRunning toolState = "running"
	toolDone    toolState = "done"
	toolFailed  toolState = "failed"
	// toolUnknown is a call that reached its tool and never reported before
	// everything stopped. Whether it took effect is not known, and showing it
	// as still running would claim work nobody is doing.
	toolUnknown toolState = "unknown"
	// toolWaiting is a call or task that has stopped to ask for something:
	// a task waiting for input, or a call held by an interrupt.
	toolWaiting toolState = "waiting"
	// toolStopped is a task whose runner reported that it was called off.
	toolStopped toolState = "stopped"
)

type block struct {
	kind   blockKind
	author string
	text   string

	// Tool and task blocks only.
	id     string
	tool   string
	args   string
	state  toolState
	result string

	// Questions blocks only: the interrupt being answered, the arc it holds,
	// the questions, and the response once one arrived.
	interrupt string
	arc       string
	questions []question
	answered  bool
	response  any
}

// question is one question an interrupt asks, in the shape the ask tool's
// request schema carries: a text answer or a choice among options.
type question struct {
	ID       string   `json:"id"`
	Text     string   `json:"text"`
	Kind     string   `json:"kind"` // text | single_choice | multi_choice
	Options  []string `json:"options,omitempty"`
	Required *bool    `json:"required,omitempty"`
}

// required reports whether the user must answer; absent means required.
func (q question) required() bool { return q.Required == nil || *q.Required }

// questionsOf reads the questions out of an interrupt's context where the
// context carries any. An interrupt is generic and asking questions is one
// use of it, so anything else reads as no questions.
func questionsOf(context any) []question {
	if context == nil {
		return nil
	}
	raw, err := json.Marshal(context)
	if err != nil {
		return nil
	}
	var parsed struct {
		Questions []question `json:"questions"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.Questions) == 0 {
		return nil
	}
	return parsed.Questions
}

// transcript is the conversation as the screen shows it.
type transcript struct {
	blocks []*block

	// streaming is the reply being typed out, and is nil between replies. It
	// is already in blocks: the pointer is kept so tokens have somewhere to
	// land.
	streaming *block

	// tools indexes tool blocks by the ID of the call that created them, so a
	// dispatch or a result finds the line it belongs to.
	tools map[string]*block

	// tasks indexes task blocks by task ID, for the same reason: everything a
	// task says lands on the one line that is already on the screen.
	tasks map[string]*block

	// interrupts indexes call-holding interrupts by interrupt ID, so the
	// response that settles one finds the call it held. Arc-wide interrupts
	// hold no call and are not indexed.
	interrupts map[string]string

	// active is the questions block being answered, and cursor the question
	// the answer keys land on. Nil between answers.
	active *block
	cursor int
}

func newTranscript() *transcript {
	return &transcript{tools: map[string]*block{}, tasks: map[string]*block{}, interrupts: map[string]string{}}
}

// fromHistory fills a transcript with a conversation that is already recorded.
func (t *transcript) fromHistory(h *history.History) {
	// A compacted session opens with the summary in force, followed by the
	// arcs above the watermark — the same shape RenderChat draws.
	if h.LastCompaction != nil {
		t.blocks = append(t.blocks, summaryBlock(h.LastCompaction.ThroughSeq, h.LastCompaction.Method, h.LastCompaction.Summary))
	}
	for _, arc := range h.Arcs {
		author := "you"
		if arc.Actor != nil {
			author = arc.Actor.UserID
		}
		stopped := arc.Status() == history.ArcStatusCancelled || arc.Status() == history.ArcStatusError
		t.blocks = append(t.blocks, &block{kind: blockUser, author: author, text: h.OpeningContent(arc)})

		for _, interrupt := range arc.Interrupts {
			if questions := questionsOf(interrupt.Context); len(questions) > 0 {
				b := &block{
					kind:      blockQuestions,
					interrupt: interrupt.ID,
					arc:       arc.ID,
					questions: questions,
					response:  interrupt.Response,
				}
				if interrupt.Status != history.InterruptPending {
					b.answered = true
				}
				t.blocks = append(t.blocks, b)
				continue
			}
			line := fmt.Sprintf("interrupt %s [%s]: %s", interrupt.ID, interrupt.Status, interrupt.Reason)
			if interrupt.Response != nil {
				line += " — answered: " + compact(interrupt.Response)
			}
			t.blocks = append(t.blocks, &block{
				kind: blockNote, text: line,
				interrupt: interrupt.ID, arc: arc.ID,
				answered: interrupt.Status != history.InterruptPending,
				response: interrupt.Response,
			})
		}

		for _, response := range arc.Responses {
			if response.Content != "" {
				t.blocks = append(t.blocks, &block{kind: blockAssistant, text: response.Content})
			}
			for _, call := range response.ToolCalls {
				t.blocks = append(t.blocks, &block{
					kind:   blockTool,
					id:     call.ID,
					tool:   call.ToolName,
					args:   compact(call.Args),
					state:  stateOf(call, stopped),
					result: compact(call.Result),
				})
			}
		}

		// Tasks come after the arc's replies rather than in the order they
		// were invoked, since a task is shown as where it has got to now. They
		// are read from the session's task table, grouped by the arc that
		// started them.
		for _, task := range h.TasksOfArc(arc.ID) {
			shown := &block{
				kind:  blockTask,
				id:    task.ID,
				tool:  task.TaskName,
				args:  compact(task.Args),
				state: taskStateOf(task),
				text:  taskTextOf(task),
			}
			t.blocks = append(t.blocks, shown)
			t.tasks[task.ID] = shown
		}
	}
}

// taskStateOf reads how a task is doing from the log.
func taskStateOf(task *history.AsyncTask) toolState {
	switch task.Status {
	case events.TaskStatusSuccess:
		return toolDone
	case events.TaskStatusFailed:
		return toolFailed
	case events.TaskStatusCancelled:
		return toolStopped
	case events.TaskStatusWaiting:
		return toolWaiting
	default:
		return toolRunning
	}
}

// taskTextOf is the last thing a task said, which for a finished one is what
// it finished with and for a running one is whatever it reported last.
func taskTextOf(task *history.AsyncTask) string {
	if task.FinishedSeq != nil {
		return compact(task.Result)
	}
	if len(task.Events) > 0 {
		last := task.Events[len(task.Events)-1]
		if last.Type == history.AsyncTaskEventInputRequested {
			return "asks: " + compact(last.Payload)
		}
		return compact(last.Payload)
	}
	return "started"
}

// token adds streamed text to the reply being written.
func (t *transcript) token(text string) {
	if t.streaming == nil {
		t.streaming = &block{kind: blockAssistant}
		t.blocks = append(t.blocks, t.streaming)
	}
	t.streaming.text += text
}

// event folds one recorded event into the transcript.
func (t *transcript) event(ev *events.Event) {
	switch payload := ev.Payload.(type) {
	case events.UserMessagePayload:
		author := payload.Actor.UserID
		if author == "" {
			author = "you"
		}
		t.blocks = append(t.blocks, &block{kind: blockUser, author: author, text: events.PartsText(payload.Content)})

	case events.AssistantMessagePayload:
		// The recorded reply settles what was said. A message with no text is
		// a message that only asked for tools, and it leaves no block behind.
		switch {
		case t.streaming != nil:
			t.streaming.text = payload.Content
			if payload.Content == "" {
				t.drop(t.streaming)
			}
		case payload.Content != "":
			t.blocks = append(t.blocks, &block{kind: blockAssistant, text: payload.Content})
		}
		t.streaming = nil

	case events.ToolCallPayload:
		called := &block{
			kind:  blockTool,
			id:    ev.ID,
			tool:  payload.ToolName,
			args:  compact(payload.Args),
			state: toolQueued,
		}
		t.blocks = append(t.blocks, called)
		t.tools[ev.ID] = called

	case events.ToolDispatchedPayload:
		if called, ok := t.tools[payload.CausationID]; ok {
			called.state = toolRunning
		}

	case events.ToolResultPayload:
		if called, ok := t.tools[payload.CausationID]; ok {
			called.state = toolDone
			if payload.IsError {
				called.state = toolFailed
			}
			called.result = compact(payload.Result)
		}

	case events.InterruptPayload:
		if payload.CausationID == "" {
			// Arc-wide: the block carries the interrupt and its arc, so a
			// plain typed message can be sent as the response to it.
			if questions := questionsOf(payload.Context); len(questions) > 0 && ev.CorrelationID != nil {
				t.blocks = append(t.blocks, &block{
					kind:      blockQuestions,
					interrupt: ev.ID,
					arc:       *ev.CorrelationID,
					questions: questions,
				})
			} else {
				held := &block{kind: blockNote, text: fmt.Sprintf("interrupt %s: the arc is held for a human — %s", ev.ID, payload.Reason)}
				if ev.CorrelationID != nil {
					held.interrupt = ev.ID
					held.arc = *ev.CorrelationID
				}
				t.blocks = append(t.blocks, held)
			}
		} else {
			t.interrupts[ev.ID] = payload.CausationID
			if called, ok := t.tools[payload.CausationID]; ok {
				called.state = toolWaiting
			}
		}

	case events.InterruptResponsePayload:
		if callID, ok := t.interrupts[payload.CausationID]; ok {
			if called, ok := t.tools[callID]; ok {
				if payload.IsRejected {
					called.state = toolFailed
					called.result = compact(payload.Response)
				} else {
					called.state = toolQueued
				}
			}
		}
		t.markAnswered(payload.CausationID, payload.Response)
		t.note(fmt.Sprintf("interrupt %s answered by %s: %s", payload.CausationID, payload.Actor.UserID, compact(payload.Response)))

	case events.AsyncTaskInvokePayload:
		started := &block{
			kind:  blockTask,
			id:    ev.ID,
			tool:  payload.TaskName,
			args:  compact(payload.Args),
			state: toolRunning,
			text:  "started",
		}
		t.blocks = append(t.blocks, started)
		t.tasks[ev.ID] = started

	case events.AsyncTaskEventPayload:
		t.onTask(payload.CausationID, toolRunning, compact(payload.Payload))

	case events.AsyncTaskInputRequestedPayload:
		t.onTask(payload.CausationID, toolWaiting, "asks: "+payload.Message)

	case events.AsyncTaskInputProvidedPayload:
		t.onTask(payload.CausationID, toolRunning, "was told: "+payload.Message)

	case events.AsyncTaskResultPayload:
		state := toolDone
		switch payload.Outcome {
		case events.AsyncTaskOutcomeFailed:
			state = toolFailed
		case events.AsyncTaskOutcomeCancelled:
			state = toolStopped
		}
		t.onTask(payload.CausationID, state, compact(payload.Result))

	case events.ErrorPayload:
		t.blocks = append(t.blocks, &block{kind: blockError, text: payload.Message})

	case events.CompactionRequestedPayload:
		t.note(fmt.Sprintf("compaction requested (watermark seq %d)", payload.Watermark))

	case events.ArcSuspendedPayload:
		t.note("arc suspended until the compaction lands")

	case events.CompactedPayload:
		t.blocks = append(t.blocks, summaryBlock(payload.ThroughSeq, payload.Method, payload.Summary))
	}
}

// summaryBlock is the block one compaction's summary gets, in the transcript
// a recorded session opens with and in the event stream as a COMPACTED lands.
func summaryBlock(through int, method, summary string) *block {
	return &block{
		kind: blockSummary,
		text: fmt.Sprintf("Summary (through seq %d, %s)\n%s", through, method, summary),
	}
}

// onTask puts the latest thing a task said on the line that task already has.
// A task reports many times and each report replaces the last, because what a
// reader wants from a line about a long job is where it has got to.
func (t *transcript) onTask(taskID string, state toolState, text string) {
	task, ok := t.tasks[taskID]
	if !ok {
		return
	}
	task.state = state
	task.text = text
}

// taskSaid shows what a task reported. It comes from the task rather than the
// log, which is written on a goroutine the interface does not watch. The line
// it lands on is the one the log's own records reach.
func (t *transcript) taskSaid(taskID, name, text string, state toolState) {
	task, ok := t.tasks[taskID]
	if !ok {
		task = &block{kind: blockTask, id: taskID, tool: name}
		t.blocks = append(t.blocks, task)
		t.tasks[taskID] = task
	}
	task.text = text
	task.state = state
}

// runningTasks names the tasks that have not finished, in the order they were
// started. It reads the transcript rather than the log, which the interface
// already keeps up to date.
//
// A task waiting on input counts as running.
func (t *transcript) runningTasks() []string {
	var names []string
	for _, b := range t.blocks {
		if b.kind == blockTask && (b.state == toolRunning || b.state == toolWaiting) {
			names = append(names, b.tool)
		}
	}
	return names
}

// note records something the harness has to say for itself.
func (t *transcript) note(text string) {
	t.blocks = append(t.blocks, &block{kind: blockNote, text: text})
}

// markAnswered records a response on every block the interrupt holds, the way
// the response event does when it arrives. The write is already durable when
// this runs, so the screen must not wait for the event to come back around:
// until it does, the block would still read pending and could be re-entered
// or answered twice.
func (t *transcript) markAnswered(interruptID string, response any) {
	for _, b := range t.blocks {
		if b.interrupt == interruptID && b.interrupt != "" {
			b.answered = true
			b.response = response
		}
	}
	if t.active != nil && t.active.interrupt == interruptID {
		t.active = nil
	}
}

// pendingQuestions returns the first unanswered questions block, or nil.
func (t *transcript) pendingQuestions() *block {
	for _, b := range t.blocks {
		if b.kind == blockQuestions && !b.answered {
			return b
		}
	}
	return nil
}

// pendingInterrupt returns the first block held by an unanswered arc-wide
// interrupt, or nil. A plain typed message is sent as that interrupt's
// response rather than opening a new arc.
func (t *transcript) pendingInterrupt() *block {
	for _, b := range t.blocks {
		if b.interrupt != "" && !b.answered {
			return b
		}
	}
	return nil
}

// fail records something that went wrong. A failed run reaches the screen
// twice, as the error the agent recorded and as the error it returned, so the
// repeat is dropped.
func (t *transcript) fail(err error) {
	t.streaming = nil
	if len(t.blocks) > 0 {
		if last := t.blocks[len(t.blocks)-1]; last.kind == blockError && last.text == err.Error() {
			return
		}
	}
	t.blocks = append(t.blocks, &block{kind: blockError, text: err.Error()})
}

func (t *transcript) drop(target *block) {
	for i, b := range t.blocks {
		if b == target {
			t.blocks = append(t.blocks[:i], t.blocks[i+1:]...)
			return
		}
	}
}

// stateOf reads how a call is doing. arcStopped says the arc is over, so a
// call with no result is not one still being worked on.
func stateOf(call *history.ToolCall, arcStopped bool) toolState {
	switch call.Status {
	case history.ToolCallStatusSuccess:
		return toolDone
	case history.ToolCallStatusPending:
		switch {
		case call.Interrupt != nil && call.Interrupt.Status == history.InterruptPending:
			return toolWaiting
		case call.Phase() != history.ToolCallPhaseDispatched:
			return toolQueued
		case arcStopped:
			return toolUnknown
		default:
			return toolRunning
		}
	default:
		return toolFailed
	}
}

// compact renders a value as one line. Tool arguments and results are JSON in
// the log, and a line of it says more here than a pretty-printed page would.
func compact(value any) string {
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return strings.Join(strings.Fields(text), " ")
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return string(encoded)
}

// truncate shortens a line to fit, marking that it was cut.
func truncate(text string, width int) string {
	if width <= 1 || len([]rune(text)) <= width {
		return text
	}
	return string([]rune(text)[:width-1]) + "…"
}
