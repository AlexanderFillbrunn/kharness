package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2aclient/agentcard"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// This file bridges one A2A agent into an agent's task surface: WithA2A
// resolves the remote agent's card with the official a2a-go SDK, maps its
// skills to task kinds, and folds a TaskSource over an a2aclient into the
// agent's tasks, so the existing name-collision checks in NewAgentLoop apply to
// remote kinds unchanged and the run's controller (or the agent's own task
// source, when the run has none — see controllerFor) starts them like any
// other task.
//
// The launch carries our task ID as the A2A taskId; the contextId comes from
// the launch args' contextId envelope (empty starts a new context the server
// generates), so conversations the model wants to continue are named by the
// model, per task. The launch response — the server's task object — is recorded
// on the ASYNC_TASK_LAUNCH_RESULT event and rendered as the start call's
// result, so the context id it carries reaches the model. When the server
// answers with a task of its own ID, that ID becomes the launch's ExternalRef,
// which is what routes the server's later callbacks to the task. Reports from
// the remote agent reach the log through the ingress, as for any runner.
//
// Logging follows docs/LOGGING.md: lines carry IDs, methods and outcomes only,
// never task arguments or input text.

// A2AConfig configures one remote A2A agent whose skills an agent offers as
// task kinds.
type A2AConfig struct {
	// Name identifies the remote agent in errors and log lines.
	Name string `yaml:"name"`

	// BaseURL is the agent's base URL; the card is resolved from
	// {BaseURL}/.well-known/agent-card.json (then /.well-known/agent.json),
	// and the card's url field is the JSON-RPC endpoint.
	BaseURL string `yaml:"base_url"`

	// HTTPClient is the client for the card fetch and every RPC. When nil,
	// one is built with a transport that resolves AuthKey per request and
	// adds Headers; pass one to control TLS, proxies, timeouts — a given
	// client gets no injected auth.
	HTTPClient *http.Client `yaml:"-"`

	// AuthKey names the secret the bearer token is resolved from, per actor
	// on the calling request's context, via the SecretStore given to WithA2A:
	// the card fetch uses the building actor's token, every RPC the calling
	// run's. The token itself never appears in the config.
	AuthKey string `yaml:"auth_key"`

	// Headers are sent on every request, after AuthToken.
	Headers map[string]string `yaml:"headers"`

	// PushNotificationURL, when set, is registered with the remote agent for
	// every launched task (tasks/pushNotificationConfig/set), so the server
	// POSTs task updates to that URL as they happen. Registration is
	// best-effort: a server without push support still runs its tasks, the
	// launch just logs that no notifications will arrive.
	PushNotificationURL string `yaml:"push_notification_url"`

	// Callback selects how task updates come back: "webhook" (the default)
	// registers PushNotificationURL per task; "stream" keeps the launch's
	// message/stream open and reports every event through StreamSink, so no
	// callback URL is needed at all.
	Callback string `yaml:"callback,omitempty"`

	// StreamSink receives every event of a streamed launch, in order, until
	// the final one. Required when Callback is "stream"; the host maps the
	// events to its own report path.
	StreamSink A2AStreamSink `yaml:"-"`

	// Timeout bounds the card fetch and each call. Zero means
	// DefaultA2ATimeout.
	Timeout time.Duration `yaml:"timeout"`

	// Logger receives the bridge's records, tagged component=a2a. Nil means
	// the agent's own logger.
	Logger *slog.Logger `yaml:"-"`
}

// DefaultA2ATimeout is how long WithA2A waits for the card and each call.
const DefaultA2ATimeout = 10 * time.Second

// WithA2A gives an agent the skills of one remote A2A agent as task kinds. The
// card is resolved while the agent is built, so an unreachable agent or a name
// collision with a local tool or task fails NewAgentLoop rather than a run.
func WithA2A(ctx context.Context, secrets common.SecretStore, cfg A2AConfig) AgentOption {
	return func(a *AgentLoop) error {
		if cfg.Logger == nil {
			cfg.Logger = a.logger
		}
		src, controller, err := connectA2A(ctx, secrets, cfg)
		if err != nil {
			return err
		}
		var all []*Task
		if a.tasks != nil {
			all = a.tasks.All()
		}
		a.tasks = NewTaskSet(append(all, src...))
		a.taskController = controller
		return nil
	}
}

// connectA2A resolves the card and builds the task source over an a2a-go
// client speaking JSON-RPC.
func connectA2A(ctx context.Context, secrets common.SecretStore, cfg A2AConfig) ([]*Task, common.TaskController, error) {
	// The build-time gate as in connectMCP: the card fetch runs under the
	// building actor's token; each RPC resolves the calling actor's.
	if _, err := resolveAuth(ctx, secrets, cfg.AuthKey); err != nil {
		return nil, nil, err
	}
	if cfg.Name == "" {
		return nil, nil, errors.New("an A2A agent needs a name")
	}
	if cfg.BaseURL == "" {
		return nil, nil, fmt.Errorf("A2A agent %s names no base URL", cfg.Name)
	}
	logger := resolveLogger(cfg.Logger).With("component", "a2a", "agent", cfg.Name)

	httpClient := cfg.HTTPClient
	if httpClient == nil && (cfg.AuthKey != "" || len(cfg.Headers) > 0) {
		httpClient = &http.Client{Transport: &headerTransport{
			base: http.DefaultTransport, secrets: secrets, authKey: cfg.AuthKey, headers: cfg.Headers,
		}}
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultA2ATimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	resolver := agentcard.NewResolver(httpClient)
	card, err := resolver.Resolve(ctx, baseURL)
	if err != nil {
		// Older agents publish the card at agent.json.
		card, err = resolver.Resolve(ctx, baseURL, agentcard.WithPath("/.well-known/agent.json"))
	}
	if err != nil {
		return nil, nil, fmt.Errorf("fetch card of A2A agent %s: %w", cfg.Name, err)
	}
	if card.URL == "" {
		card.URL = baseURL
	}
	if card.PreferredTransport == "" {
		card.PreferredTransport = a2a.TransportProtocolJSONRPC
	}

	registry := common.NewTaskRegistry()
	for _, skill := range card.Skills {
		name := skill.ID
		if name == "" {
			name = skill.Name
		}
		if name == "" {
			continue
		}
		description := skill.Description
		if description == "" {
			description = card.Description
		}
		if err := registry.RegisterTask(common.TaskMetadata{
			Name:        name,
			Description: description,
			InputSchema: a2aLaunchSchema(),
		}); err != nil {
			return nil, nil, fmt.Errorf("A2A agent %s: %w", cfg.Name, err)
		}
	}

	client, err := a2aclient.NewFromCard(ctx, card,
		a2aclient.WithConfig(a2aclient.Config{
			PreferredTransports: []a2a.TransportProtocol{a2a.TransportProtocolJSONRPC},
		}),
		a2aclient.WithJSONRPCTransport(httpClient),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to A2A agent %s at %s: %w", cfg.Name, card.URL, err)
	}
	logger.InfoContext(ctx, "A2A agent card loaded", "skills", len(card.Skills), "endpoint", card.URL)

	controller := NewA2AController(client, cfg, timeout, logger)
	tasks := make([]*Task, 0, len(registry.All()))
	for _, meta := range registry.All() {
		meta := meta
		tasks = append(tasks, &Task{
			Metadata: meta,
			Invoke: func(ctx context.Context, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
				return controller.Start(ctx, meta.Name, ref, args)
			},
		})
	}
	return tasks, controller, nil
}

// a2aLaunchSchema is the model-facing args schema of an A2A skill: an
// envelope carrying the optional conversation context and the actual args.
// The context id is A2A-specific bookkeeping the model manages — pass the one
// a previous task of this agent returned to continue that conversation, omit
// it to start a new one — so it lives in the args, not in the task model.
func a2aLaunchSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"description": "Launch arguments for one task of this remote agent: the conversation " +
			"context to run it in (optional) and the task's actual arguments.",
		"properties": map[string]any{
			"contextId": map[string]any{
				"type": "string",
				"description": "The conversation at the remote agent this task belongs to. Tasks started " +
					"with the same context id share that agent's conversation state, so a follow-up task " +
					"sees what earlier tasks in the conversation did and said. Omit it to start a new " +
					"conversation — the agent then assigns a fresh context id, which comes back in the " +
					"launch response. To continue an existing conversation with a new task, pass the " +
					"context id a previous task of this agent returned. Every task gets its own task id " +
					"regardless of the context.",
			},
			"args": map[string]any{
				"type":        "object",
				"description": "The task's actual arguments, sent to the remote agent as the task's input.",
			},
		},
		"required": []any{"args"},
	}
}

// a2aLaunchArgs unwraps the launch envelope {contextId?, args}: the context id
// the model passed to continue a conversation (empty for a new one), and the
// actual task args. Args that are not the envelope are taken as they are.
func a2aLaunchArgs(args any) (contextID string, payload any) {
	m, ok := args.(map[string]any)
	if !ok {
		return "", args
	}
	inner, ok := m["args"]
	if !ok {
		return "", args
	}
	if cid, ok := m["contextId"].(string); ok {
		contextID = cid
	}
	return contextID, inner
}

// A2AStreamSink receives every event of a streamed launch (message/stream),
// in order, until the final one. The task ref is passed alongside because the
// events name the server's own task ID, which is not in the log until the
// launch result is persisted — after the stream has been running. The host
// maps the events onto its own report path — the agent never imports the
// ingress.
type A2AStreamSink func(ctx context.Context, ref common.TaskRef, ev a2a.Event) error

// NewA2AController builds the controller for one remote agent per the
// configured callback: "stream" returns a streamController that reports each
// streamed event through cfg.StreamSink; anything else (the default) returns
// a webhookController that registers cfg.PushNotificationURL per task.
func NewA2AController(client *a2aclient.Client, cfg A2AConfig, timeout time.Duration, logger *slog.Logger) common.TaskController {
	base := &webhookController{client: client, timeout: timeout, logger: logger, pushURL: cfg.PushNotificationURL}
	if cfg.Callback == "stream" {
		return &streamController{webhookController: base, sink: cfg.StreamSink}
	}
	return base
}

// webhookController starts remote tasks over message/send and registers the
// push URL for each launch, so the server POSTs task updates to it. It is
// process-bound — it runs in the process that started the task — but holds
// no per-task state: the vendor task ID a server assigned lives in the log's
// launch-result event, and callers hand it back in the TaskAddress they read
// from the fold.
type webhookController struct {
	client  *a2aclient.Client
	timeout time.Duration
	logger  *slog.Logger
	pushURL string
}

// streamController is a webhookController whose Start streams: the launch's
// message/stream stays open until the final event, and every event goes to the
// sink as it arrives. Cancel and ProvideInput are the webhook controller's —
// both address the task by its ID over plain RPC.
type streamController struct {
	*webhookController
	sink A2AStreamSink
}

// Start sends the task's args as a message with our task ID as the A2A taskId
// and the contextId from the launch envelope (empty starts a new context the
// server generates), so conversations the model continues share one context.
// The task object in the reply, when there is one, carries the server's own
// ID, which becomes the launch's ExternalRef.
func (c *webhookController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	contextID, payload := a2aLaunchArgs(args)
	res, err := c.client.SendMessage(ctx, &a2a.MessageSendParams{Message: &a2a.Message{
		ID:        a2a.NewMessageID(),
		Role:      a2a.MessageRoleUser,
		TaskID:    a2a.TaskID(ref.ID),
		ContextID: contextID,
		Parts:     a2aParts(payload),
	}})
	if err != nil {
		return nil, err
	}
	externalRef := ref.ID
	if task, ok := res.(*a2a.Task); ok && task.ID != "" {
		externalRef = string(task.ID)
	}
	c.logger.DebugContext(ctx, "A2A task started", "task", ref.ID, "external_ref", externalRef)
	return &common.TaskLaunch{ExternalRef: externalRef, Response: res}, nil
}

// RegisterPush registers the push URL for a launched task. The loop calls it
// only after the launch result is persisted, so the external ref is already
// in the log when the server starts pushing — a notification naming the
// server's task ID then resolves even if it arrives the instant the config
// is set. Best-effort: a server without push support still runs the task, it
// just never notifies. No-op when no push URL is configured (stream mode).
func (c *webhookController) RegisterPush(ctx context.Context, addr common.TaskAddress) error {
	if c.pushURL == "" || addr.ExternalRef == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if _, err := c.client.SetTaskPushConfig(ctx, &a2a.TaskPushConfig{
		TaskID: a2a.TaskID(addr.ExternalRef),
		Config: a2a.PushConfig{URL: c.pushURL},
	}); err != nil {
		c.logger.WarnContext(ctx, "could not register push notifications; the task runs without them", "task", addr.ExternalRef, "error", err)
	}
	return nil
}

// Cancel asks the remote task to stop, addressed by the vendor task ID the
// launch recorded.
func (c *webhookController) Cancel(ctx context.Context, addr common.TaskAddress, reason string) error {
	if addr.ExternalRef == "" {
		return fmt.Errorf("task has no external ref in the log: it was never launched")
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.client.CancelTask(ctx, &a2a.TaskIDParams{
		ID:       a2a.TaskID(addr.ExternalRef),
		Metadata: map[string]any{"reason": reason},
	})
	return err
}

// ProvideInput answers a waiting remote task with a message on the same task,
// addressed by the vendor task ID alone — A2A needs no context id once the
// task exists. The request ID rides in the message metadata for the server to
// correlate.
func (c *webhookController) ProvideInput(ctx context.Context, addr common.TaskAddress, requestID, input string) error {
	if addr.ExternalRef == "" {
		return fmt.Errorf("task has no external ref in the log: it was never launched")
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.client.SendMessage(ctx, &a2a.MessageSendParams{Message: &a2a.Message{
		ID:       a2a.NewMessageID(),
		Role:     a2a.MessageRoleUser,
		TaskID:   a2a.TaskID(addr.ExternalRef),
		Metadata: map[string]any{"request_id": requestID},
		Parts:    a2a.ContentParts{a2a.TextPart{Text: input}},
	}})
	return err
}

// Start streams the launch (message/stream): every event goes to the sink as
// it arrives, and the launch returns at the final event with the first task
// object as its response. No push URL is registered — the stream is the
// callback. A stream error after the task started ends the launch, not the
// task: what became of it is the server's next resubscribe to say.
func (c *streamController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	contextID, payload := a2aLaunchArgs(args)
	var launch *common.TaskLaunch
	stream := c.client.SendStreamingMessage(ctx, &a2a.MessageSendParams{Message: &a2a.Message{
		ID:        a2a.NewMessageID(),
		Role:      a2a.MessageRoleUser,
		TaskID:    a2a.TaskID(ref.ID),
		ContextID: contextID,
		Parts:     a2aParts(payload),
	}})
	for ev, err := range stream {
		if err != nil {
			if launch == nil {
				return nil, err
			}
			c.logger.WarnContext(ctx, "A2A task stream failed mid-task", "task", ref.ID, "error", err)
			break
		}
		if c.sink != nil {
			if serr := c.sink(ctx, ref, ev); serr != nil {
				c.logger.WarnContext(ctx, "A2A event sink refused an event", "task", ref.ID, "error", serr)
			}
		}
		if task, ok := ev.(*a2a.Task); ok && launch == nil {
			externalRef := ref.ID
			if task.ID != "" {
				externalRef = string(task.ID)
			}
			launch = &common.TaskLaunch{ExternalRef: externalRef, Response: ev}
		}
		if sue, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && sue.Final {
			break
		}
	}
	if launch == nil {
		return nil, fmt.Errorf("A2A task %s stream ended without a task", ref.ID)
	}
	c.logger.DebugContext(ctx, "A2A task started", "task", ref.ID, "external_ref", launch.ExternalRef)
	return launch, nil
}

// a2aParts carries the task's args as message parts: a data part when the
// args are a JSON object, a text part holding the JSON otherwise.
func a2aParts(args any) a2a.ContentParts {
	if m, ok := args.(map[string]any); ok {
		return a2a.ContentParts{a2a.DataPart{Data: m}}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		raw = []byte(fmt.Sprintf("%v", args))
	}
	return a2a.ContentParts{a2a.TextPart{Text: string(raw)}}
}
