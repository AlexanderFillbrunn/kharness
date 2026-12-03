package catalog

import (
	"context"
	"fmt"
	"net/http"

	"fillbrunn.ai/kube-agent/proto/pkg/webhooks"
)

// Catalog webhook events. Authorize and every *.before are delivered
// synchronously (the reply decides); every *.after is delivered
// asynchronously (notification only).
const (
	EventAuthorize            webhooks.Event = "authorize"
	EventSessionCreateBefore  webhooks.Event = "session.create.before"
	EventSessionCreateAfter   webhooks.Event = "session.create.after"
	EventSessionUpdateBefore  webhooks.Event = "session.update.before"
	EventSessionUpdateAfter   webhooks.Event = "session.update.after"
	EventSessionDeleteBefore  webhooks.Event = "session.delete.before"
	EventSessionDeleteAfter   webhooks.Event = "session.delete.after"
	EventSessionMessageBefore webhooks.Event = "session.message.before"
	EventAgentCreateBefore    webhooks.Event = "agent.create.before"
	EventAgentCreateAfter     webhooks.Event = "agent.create.after"
	EventAgentUpdateBefore    webhooks.Event = "agent.update.before"
	EventAgentUpdateAfter     webhooks.Event = "agent.update.after"
	EventAgentDeleteBefore    webhooks.Event = "agent.delete.before"
	EventAgentDeleteAfter     webhooks.Event = "agent.delete.after"
)

// allCatalogEvents is every catalog event name, for validating the URLs map.
var allCatalogEvents = []webhooks.Event{
	EventAuthorize,
	EventSessionCreateBefore, EventSessionCreateAfter,
	EventSessionUpdateBefore, EventSessionUpdateAfter,
	EventSessionDeleteBefore, EventSessionDeleteAfter,
	EventSessionMessageBefore,
	EventAgentCreateBefore, EventAgentCreateAfter,
	EventAgentUpdateBefore, EventAgentUpdateAfter,
	EventAgentDeleteBefore, EventAgentDeleteAfter,
}

// WebhookHooks bridges the catalog Hooks to webhook URLs on top of the shared
// delivery core (proto/pkg/webhooks): Authorize and the Before* hooks are
// delivered synchronously and their reply decides, the After* hooks are
// notified asynchronously. Delivery logs URL, status and attempt only —
// never payload contents or headers.
type WebhookHooks struct {
	d *webhooks.Dispatcher
}

// NewWebhooks builds the bridge: urls maps event names to POST URLs (unknown
// event names are a construction error, so a typo is not silently
// undelivered traffic). client nil builds a default client; allowInsecure
// permits http:// URLs, for tests. The dispatcher starts no workers until the
// first async delivery and should be closed with Close.
func NewWebhooks(urls map[webhooks.Event]string, client *http.Client, allowInsecure bool) (*WebhookHooks, error) {
	if len(urls) == 0 {
		return nil, fmt.Errorf("catalog: no webhook URLs configured")
	}
	cfg := webhooks.Config{AllowInsecure: allowInsecure, HTTPClient: client, Events: map[webhooks.Event]webhooks.DeliveryConfig{}}
	for ev, u := range urls {
		if !knownCatalogEvent(ev) {
			return nil, fmt.Errorf("catalog: unknown event %q", ev)
		}
		cfg.Events[ev] = webhooks.DeliveryConfig{URL: u}
	}
	d, err := webhooks.New(cfg)
	if err != nil {
		return nil, err
	}
	return &WebhookHooks{d: d}, nil
}

// Close drains and stops the dispatcher.
func (h *WebhookHooks) Close(ctx context.Context) error { return h.d.Close(ctx) }

// Compose returns the catalog Hooks backed by the webhooks, merged with local
// hooks where given: a local hook always decides first and the webhook is
// then notified asynchronously; where no local hook is set, a sync webhook
// decides and an async one lets the operation pass.
func (h *WebhookHooks) Compose(local Hooks) Hooks {
	d := h.d
	var out Hooks
	out.Authorize = webhooks.Decide(d, EventAuthorize, local.Authorize, AuthorizeDecision{Allow: true}, webhooks.DeliverySync)
	out.BeforeSessionCreate = webhooks.Decide(d, EventSessionCreateBefore, local.BeforeSessionCreate, Change{}, webhooks.DeliverySync)
	out.AfterSessionCreate = webhooks.Info(d, EventSessionCreateAfter, local.AfterSessionCreate)
	out.BeforeSessionUpdate = webhooks.Decide(d, EventSessionUpdateBefore, local.BeforeSessionUpdate, Change{}, webhooks.DeliverySync)
	out.AfterSessionUpdate = webhooks.Info(d, EventSessionUpdateAfter, local.AfterSessionUpdate)
	out.BeforeSessionDelete = webhooks.Decide(d, EventSessionDeleteBefore, local.BeforeSessionDelete, Change{}, webhooks.DeliverySync)
	out.AfterSessionDelete = webhooks.Info(d, EventSessionDeleteAfter, local.AfterSessionDelete)
	decideMessage := webhooks.Decide(d, EventSessionMessageBefore, adaptMessage(local.BeforeMessage), Change{}, webhooks.DeliverySync)
	out.BeforeMessage = func(ctx context.Context, s *Session, content string) (Change, error) {
		return decideMessage(ctx, MessageRequest{Session: s, Content: content})
	}
	out.BeforeAgentCreate = webhooks.Decide(d, EventAgentCreateBefore, local.BeforeAgentCreate, Change{}, webhooks.DeliverySync)
	out.AfterAgentCreate = webhooks.Info(d, EventAgentCreateAfter, local.AfterAgentCreate)
	out.BeforeAgentUpdate = webhooks.Decide(d, EventAgentUpdateBefore, local.BeforeAgentUpdate, Change{}, webhooks.DeliverySync)
	out.AfterAgentUpdate = webhooks.Info(d, EventAgentUpdateAfter, local.AfterAgentUpdate)
	out.BeforeAgentDelete = webhooks.Decide(d, EventAgentDeleteBefore, local.BeforeAgentDelete, Change{}, webhooks.DeliverySync)
	out.AfterAgentDelete = webhooks.Info(d, EventAgentDeleteAfter, local.AfterAgentDelete)
	return out
}

// Hooks returns the webhook-backed Hooks with no local hooks.
func (h *WebhookHooks) Hooks() Hooks { return h.Compose(Hooks{}) }

// MessageRequest is the BeforeMessage payload on the wire.
type MessageRequest struct {
	Session *Session `json:"session"`
	Content string   `json:"content"`
}

// adaptMessage lifts the two-argument BeforeMessage signature onto the
// single-request Decide helper.
func adaptMessage(local func(ctx context.Context, s *Session, content string) (Change, error)) func(context.Context, MessageRequest) (Change, error) {
	if local == nil {
		return nil
	}
	return func(ctx context.Context, m MessageRequest) (Change, error) {
		return local(ctx, m.Session, m.Content)
	}
}

func knownCatalogEvent(e webhooks.Event) bool {
	for _, known := range allCatalogEvents {
		if e == known {
			return true
		}
	}
	return false
}
