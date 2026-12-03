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

// WithWebhooks attaches the dispatcher to an agent by composing it into the
// agent's hooks — nothing else: the agent holds no reference to the
// dispatcher. A local hook always decides first, and where one is set the
// webhook is notified asynchronously and cannot override it; where none is
// set, a sync webhook decides and an async one lets the step pass. Apply
// WithWebhooks after WithHooks: options run in order, and a later WithHooks
// replaces the whole set, webhooks included.
func WithWebhooks(w *Webhooks) AgentOption {
	return func(a *Agent) error {
		if w == nil {
			return errors.New("webhooks need a non-nil *Webhooks")
		}
		a.hooks = Compose(w, a.hooks)
		return nil
	}
}

// Compose wraps every hook point of local with its webhook delivery, for a
// consumer that attaches the dispatcher through WithHooks itself:
// WithHooks(Compose(w, myHooks)).
func Compose(w *Webhooks, local Hooks) Hooks {
	var out Hooks
	run := ToolCallEffects{}
	out.BeforeRun = webhooks.Decide(w, EventRunBefore, local.BeforeRun, RunDecision{Pass: true}, DeliverySync)
	out.AfterRun = webhooks.Info(w, EventRunAfter, local.AfterRun)
	out.BeforeAssistant = webhooks.Decide(w, EventAssistantBefore, local.BeforeAssistant, AssistantRequestChanges{}, DeliverySync)
	out.AfterAssistant = webhooks.Decide(w, EventAssistantAfter, local.AfterAssistant, AssistantReplyChanges{}, DeliveryAsync)
	out.BeforeToolCall = webhooks.Decide(w, EventToolCallBefore, local.BeforeToolCall, run, DeliverySync)
	out.AfterToolCall = webhooks.Decide(w, EventToolCallAfter, local.AfterToolCall, ToolCallChanges{}, DeliveryAsync)
	out.BeforeTaskStart = webhooks.Decide(w, EventTaskStartBefore, local.BeforeTaskStart, TaskStartEffects{}, DeliverySync)
	out.BeforeTaskCancel = webhooks.Decide(w, EventTaskCancelBefore, local.BeforeTaskCancel, TaskCancelEffects{}, DeliverySync)
	out.BeforeTaskInput = webhooks.Decide(w, EventTaskInputBefore, local.BeforeTaskInput, TaskInputEffects{}, DeliverySync)
	out.AfterTaskResult = webhooks.Info(w, EventTaskResultAfter, local.AfterTaskResult)
	out.AfterTaskEvent = webhooks.Info(w, EventTaskEventAfter, local.AfterTaskEvent)
	out.BeforeSkillLoad = webhooks.Decide(w, EventSkillLoadBefore, local.BeforeSkillLoad, run, DeliverySync)
	out.AfterSkillLoad = webhooks.Decide(w, EventSkillLoadAfter, local.AfterSkillLoad, ToolCallChanges{}, DeliveryAsync)
	out.BeforeInterrupt = webhooks.Decide(w, EventInterruptBefore, local.BeforeInterrupt, InterruptChanges{}, DeliverySync)
	out.AfterInterrupt = webhooks.Info(w, EventInterruptAfter, local.AfterInterrupt)
	out.BeforeInterruptResponse = webhooks.Decide(w, EventInterruptResponseBefore, local.BeforeInterruptResponse, InterruptResponseChanges{}, DeliverySync)
	out.AfterInterruptResponse = webhooks.Info(w, EventInterruptResponseAfter, local.AfterInterruptResponse)
	out.AfterArcClosed = webhooks.Info(w, EventArcClosedAfter, local.AfterArcClosed)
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
