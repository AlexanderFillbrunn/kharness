package catalog

import (
	"fillbrunn.ai/kube-agent/proto/pkg/common"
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

// Hooks returns the catalog Hooks backed purely by the webhooks: Authorize and
// the Before* hooks are delivered synchronously and their reply is the result,
// the After* hooks are notified asynchronously. There is no stacking with
// local hooks — a local hook that also wants the webhook fired wraps
// webhooks.SyncHandler / AsyncHandler around Dispatcher() itself.
func (h *WebhookHooks) Hooks() Hooks {
	d := h.d
	var out Hooks
	out.Authorize = webhooks.SyncHandler[AuthorizeRequest, AuthorizeDecision](d, EventAuthorize, AuthorizeDecision{Allow: true}, webhooks.DeliverySync)
	out.BeforeSessionCreate = webhooks.SyncHandler[*Session, Change](d, EventSessionCreateBefore, Change{}, webhooks.DeliverySync)
	out.AfterSessionCreate = webhooks.AsyncHandler[*Session](d, EventSessionCreateAfter)
	out.BeforeSessionUpdate = webhooks.SyncHandler[*Session, Change](d, EventSessionUpdateBefore, Change{}, webhooks.DeliverySync)
	out.AfterSessionUpdate = webhooks.AsyncHandler[*Session](d, EventSessionUpdateAfter)
	out.BeforeSessionDelete = webhooks.SyncHandler[*Session, Change](d, EventSessionDeleteBefore, Change{}, webhooks.DeliverySync)
	out.AfterSessionDelete = webhooks.AsyncHandler[string](d, EventSessionDeleteAfter)
	callMessage := webhooks.SyncHandler[MessageRequest, Change](d, EventSessionMessageBefore, Change{}, webhooks.DeliverySync)
	out.BeforeMessage = func(ctx context.Context, s *Session, content string) (Change, error) {
		return callMessage(ctx, MessageRequest{Session: s, Content: content})
	}
	out.BeforeAgentCreate = webhooks.SyncHandler[*common.AgentDefinition, Change](d, EventAgentCreateBefore, Change{}, webhooks.DeliverySync)
	out.AfterAgentCreate = webhooks.AsyncHandler[*common.AgentDefinition](d, EventAgentCreateAfter)
	out.BeforeAgentUpdate = webhooks.SyncHandler[*common.AgentDefinition, Change](d, EventAgentUpdateBefore, Change{}, webhooks.DeliverySync)
	out.AfterAgentUpdate = webhooks.AsyncHandler[*common.AgentDefinition](d, EventAgentUpdateAfter)
	out.BeforeAgentDelete = webhooks.SyncHandler[string, Change](d, EventAgentDeleteBefore, Change{}, webhooks.DeliverySync)
	out.AfterAgentDelete = webhooks.AsyncHandler[string](d, EventAgentDeleteAfter)
	return out
}

// Dispatcher exposes the underlying delivery core, so a local hook can fire
// webhook deliveries itself via webhooks.SyncHandler / AsyncHandler.
func (h *WebhookHooks) Dispatcher() *webhooks.Dispatcher { return h.d }

// MessageRequest is the BeforeMessage payload on the wire.
type MessageRequest struct {
	Session *Session `json:"session"`
	Content string   `json:"content"`
}

func knownCatalogEvent(e webhooks.Event) bool {
	for _, known := range allCatalogEvents {
		if e == known {
			return true
		}
	}
	return false
}
