package agent

import (
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/webhooks"
)

// The agent's webhook surface is the generic delivery core in
// proto/pkg/webhooks plus the agent's hook-point names: Webhooks is a
// webhooks.Dispatcher, WebhookEvent a webhooks.Event, and Compose wraps the
// agent's Hooks so every firing is also delivered to the configured URLs.
// See docs/WEBHOOKS.md for the wire format.

// WebhookEvent names one agent hook point on the wire, and keys
// WebhookConfig.Events.
type WebhookEvent = webhooks.Event

const (
	EventRunBefore               WebhookEvent = "run.before"
	EventRunAfter                WebhookEvent = "run.after"
	EventAssistantBefore         WebhookEvent = "assistant.before"
	EventAssistantAfter          WebhookEvent = "assistant.after"
	EventToolCallBefore          WebhookEvent = "tool_call.before"
	EventToolCallAfter           WebhookEvent = "tool_call.after"
	EventTaskStartBefore         WebhookEvent = "task.start.before"
	EventTaskCancelBefore        WebhookEvent = "task.cancel.before"
	EventTaskInputBefore         WebhookEvent = "task.input.before"
	EventTaskResultAfter         WebhookEvent = "task.result.after"
	EventTaskEventAfter          WebhookEvent = "task.event.after"
	EventSkillLoadBefore         WebhookEvent = "skill.load.before"
	EventSkillLoadAfter          WebhookEvent = "skill.load.after"
	EventInterruptBefore         WebhookEvent = "interrupt.before"
	EventInterruptAfter          WebhookEvent = "interrupt.after"
	EventInterruptResponseBefore WebhookEvent = "interrupt_response.before"
	EventInterruptResponseAfter  WebhookEvent = "interrupt_response.after"
	EventArcClosedAfter          WebhookEvent = "arc.closed.after"
)

// allWebhookEvents is every event name, for validating Events keys.
var allWebhookEvents = []WebhookEvent{
	EventRunBefore, EventRunAfter,
	EventAssistantBefore, EventAssistantAfter,
	EventToolCallBefore, EventToolCallAfter,
	EventTaskStartBefore, EventTaskCancelBefore, EventTaskInputBefore,
	EventTaskResultAfter, EventTaskEventAfter,
	EventSkillLoadBefore, EventSkillLoadAfter,
	EventInterruptBefore, EventInterruptAfter,
	EventInterruptResponseBefore, EventInterruptResponseAfter,
	EventArcClosedAfter,
}

// DeliveryMode, FailPolicy, DeliveryConfig and WebhookConfig are the core's.
type (
	DeliveryMode   = webhooks.DeliveryMode
	FailPolicy     = webhooks.FailPolicy
	DeliveryConfig = webhooks.DeliveryConfig
	WebhookConfig  = webhooks.Config
	Webhooks       = webhooks.Dispatcher
)

const (
	DeliveryAuto             = webhooks.DeliveryAuto
	DeliverySync             = webhooks.DeliverySync
	DeliveryAsync            = webhooks.DeliveryAsync
	FailAuto                 = webhooks.FailAuto
	FailClosed               = webhooks.FailClosed
	FailOpen                 = webhooks.FailOpen
	DefaultWebhookTimeout    = webhooks.DefaultWebhookTimeout
	DefaultWebhookMaxRetries = webhooks.DefaultWebhookMaxRetries
	DefaultWebhookBackoffMin = webhooks.DefaultWebhookBackoffMin
	DefaultWebhookBackoffMax = webhooks.DefaultWebhookBackoffMax
	DefaultWebhookWorkers    = webhooks.DefaultWebhookWorkers
	DefaultWebhookQueueSize  = webhooks.DefaultWebhookQueueSize
	DefaultMaxPayloadBytes   = webhooks.DefaultMaxPayloadBytes
)

// NewWebhooks validates the config — event keys must be known agent hook
// points, so a typo is a construction error — and builds the dispatcher. The
// dispatcher's deliveries log to the run's logger (agent.LoggerFrom) where the
// firing hook's context carries one.
func NewWebhooks(cfg WebhookConfig) (*Webhooks, error) {
	for ev := range cfg.Events {
		if !knownWebhookEvent(ev) {
			return nil, fmt.Errorf("webhooks: unknown event %q", ev)
		}
	}
	if cfg.LoggerFromCtx == nil {
		cfg.LoggerFromCtx = LoggerFrom
	}
	return webhooks.New(cfg)
}

// WithWebhooks attaches the dispatcher to an agent by setting its hooks to
// the webhook-backed ones — nothing else: the agent holds no reference to the
// dispatcher. A sync webhook decides, an async one lets the step pass. There
// is no stacking with local hooks: options run in order and a later WithHooks
// or WithWebhooks replaces the whole set. A local hook that also wants the
// webhook fired wraps it itself with webhooks.SyncHandler / AsyncHandler.
func WithWebhooks(w *Webhooks) AgentOption {
	return func(a *AgentLoop) error {
		if w == nil {
			return errors.New("webhooks need a non-nil *Webhooks")
		}
		a.hooks = Compose(w)
		return nil
	}
}

// Compose returns the agent's hook points backed by the webhook URLs. For a
// consumer that attaches the dispatcher through WithHooks itself:
// WithHooks(Compose(w)).
func Compose(w *Webhooks) Hooks {
	var out Hooks
	run := ToolCallEffects{}
	out.BeforeRun = webhooks.SyncHandler[RunView, RunDecision](w, EventRunBefore, RunDecision{Pass: true}, DeliverySync)
	out.AfterRun = webhooks.AsyncHandler[RunSummary](w, EventRunAfter)
	out.BeforeAssistant = webhooks.SyncHandler[AssistantRequest, AssistantRequestChanges](w, EventAssistantBefore, AssistantRequestChanges{}, DeliverySync)
	out.AfterAssistant = webhooks.SyncHandler[AssistantReply, AssistantReplyChanges](w, EventAssistantAfter, AssistantReplyChanges{}, DeliveryAsync)
	out.BeforeToolCall = webhooks.SyncHandler[ToolCallView, ToolCallEffects](w, EventToolCallBefore, run, DeliverySync)
	out.AfterToolCall = webhooks.SyncHandler[ToolCallResult, ToolCallChanges](w, EventToolCallAfter, ToolCallChanges{}, DeliveryAsync)
	out.BeforeTaskStart = webhooks.SyncHandler[TaskStartView, TaskStartEffects](w, EventTaskStartBefore, TaskStartEffects{}, DeliverySync)
	out.BeforeTaskCancel = webhooks.SyncHandler[TaskCancelView, TaskCancelEffects](w, EventTaskCancelBefore, TaskCancelEffects{}, DeliverySync)
	out.BeforeTaskInput = webhooks.SyncHandler[TaskInputView, TaskInputEffects](w, EventTaskInputBefore, TaskInputEffects{}, DeliverySync)
	out.AfterTaskResult = webhooks.AsyncHandler[TaskResultView](w, EventTaskResultAfter)
	out.AfterTaskEvent = webhooks.AsyncHandler[TaskEventView](w, EventTaskEventAfter)
	out.BeforeSkillLoad = webhooks.SyncHandler[ToolCallView, ToolCallEffects](w, EventSkillLoadBefore, run, DeliverySync)
	out.AfterSkillLoad = webhooks.SyncHandler[ToolCallResult, ToolCallChanges](w, EventSkillLoadAfter, ToolCallChanges{}, DeliveryAsync)
	out.BeforeInterrupt = webhooks.SyncHandler[InterruptRequest, InterruptChanges](w, EventInterruptBefore, InterruptChanges{}, DeliverySync)
	out.AfterInterrupt = webhooks.AsyncHandler[InterruptView](w, EventInterruptAfter)
	out.BeforeInterruptResponse = webhooks.SyncHandler[InterruptResponseView, InterruptResponseChanges](w, EventInterruptResponseBefore, InterruptResponseChanges{}, DeliverySync)
	out.AfterInterruptResponse = webhooks.AsyncHandler[InterruptResponseView](w, EventInterruptResponseAfter)
	out.AfterArcClosed = webhooks.AsyncHandler[ArcSummary](w, EventArcClosedAfter)
	return out
}

func knownWebhookEvent(e WebhookEvent) bool {
	for _, known := range allWebhookEvents {
		if e == known {
			return true
		}
	}
	return false
}
