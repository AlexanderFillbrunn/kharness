package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2aclient/agentcard"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// This file bridges one A2A agent into a task source: A2ASource resolves the
// remote agent's card with the official a2a-go SDK, maps its skills to task
// kinds named "<agent name>/<skill>", and pairs them with the controller that
// starts them — combined with other sources by CombineTaskSources and handed
// to the agent as one WithTasks(set, controller).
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

	// Callback selects how the remote agent reports task progress back.
	Callback A2ACallback `yaml:"callback,omitempty"`

	// WebhookHandler serves A2A push notifications in in_process mode. The
	// controller starts a loopback listener for it lazily, on the first task
	// start, and Stop closes it. Nil in api and stream mode.
	WebhookHandler http.Handler `yaml:"-"`

	// StreamSink receives every event of a streamed task, in order, until
	// the final one. Required in stream mode; a nil sink logs and drops.
	StreamSink A2AStreamSink `yaml:"-"`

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

	// Timeout bounds the card fetch and each call. Zero means
	// DefaultA2ATimeout.
	Timeout time.Duration `yaml:"timeout"`

	// Logger receives the bridge's records, tagged component=a2a. Nil means
	// the agent's own logger.
	Logger *slog.Logger `yaml:"-"`
}

// DefaultA2ATimeout is how long WithA2A waits for the card and each call.
const DefaultA2ATimeout = 10 * time.Second

// A2A callback modes: how the remote agent reports task progress.
const (
	// A2ACallbackInProcess is the default: the host serves a webhook on
	// loopback and registers it per task as the push notification URL.
	A2ACallbackInProcess = "in_process"
	// A2ACallbackAPI advertises the api service's public /a2a/notify URL as
	// the push notification URL; no local listener.
	A2ACallbackAPI = "api"
	// A2ACallbackStream keeps message/stream open and hands every event to
	// the host's StreamSink; no callback URL at all.
	A2ACallbackStream = "stream"
	// A2ACallbackPoll polls tasks/get until a terminal state, for remotes
	// that neither stream nor accept push registrations.
	A2ACallbackPoll = "poll"
	// A2ACallbackAuto picks the mode from the agent card's capabilities:
	// stream when the card advertises streaming, in_process (or api when
	// api_url is set) when it advertises push notifications, poll otherwise.
	// It is the default when no mode is set.
	A2ACallbackAuto = "auto"
)

// DefaultA2APollInterval is how often poll mode asks the remote for task
// state when no interval is configured.
const DefaultA2APollInterval = 2 * time.Second

// DefaultA2ANotifyPath is the webhook path push modes register and serve.
const DefaultA2ANotifyPath = "/a2a/notify"

// notifyPath returns the configured webhook path, defaulted.
func (c A2ACallback) notifyPath() string {
	if c.NotifyPath == "" {
		return DefaultA2ANotifyPath
	}
	return c.NotifyPath
}

// A2ACallback configures the callback mode of one remote agent.
type A2ACallback struct {
	// Mode is one of auto | in_process | api | stream | poll; empty and
	// "auto" resolve from the agent card's capabilities.
	Mode string `yaml:"mode,omitempty"`
	// APIURL is the api service's public base URL, required in api mode.
	APIURL string `yaml:"api_url,omitempty"`
	// Interval is how often poll mode asks for task state; zero means
	// DefaultA2APollInterval.
	Interval time.Duration `yaml:"interval,omitempty"`
	// NotifyPath is the webhook path push modes register and serve; zero
	// means DefaultA2ANotifyPath ("/a2a/notify").
	NotifyPath string `yaml:"notify_path,omitempty"`
}

// resolve picks the effective mode: an explicit mode wins; auto (the
// default) reads the card's capabilities.
func (c A2ACallback) resolve(card *a2a.AgentCard) string {
	switch c.Mode {
	case "", A2ACallbackAuto:
		switch {
		case card != nil && card.Capabilities.Streaming:
			return A2ACallbackStream
		case card != nil && card.Capabilities.PushNotifications:
			if c.APIURL != "" {
				return A2ACallbackAPI
			}
			return A2ACallbackInProcess
		default:
			return A2ACallbackPoll
		}
	default:
		return c.Mode // the factory reports an unknown mode
	}
}

// A2AStreamSink receives one event of a streamed A2A task, in stream order,
// until the final event.
type A2AStreamSink func(ctx context.Context, ref common.TaskRef, ev a2a.Event)

// NewA2AController returns the controller for one connected remote agent,
// chosen by cfg.Callback.Mode: pushController for in_process and api
// (in_process serves cfg.WebhookHandler on a loopback listener started
// lazily; api registers cfg.Callback.APIURL+"/a2a/notify"), streamController
// for stream. An unknown mode is an error.
func NewA2AController(client *a2aclient.Client, cfg A2AConfig, card *a2a.AgentCard, timeout time.Duration, logger *slog.Logger) (common.TaskController, error) {
	base := &a2aController{client: client, timeout: timeout, logger: logger}
	sink := cfg.StreamSink
	if sink == nil {
		sink = func(context.Context, common.TaskRef, a2a.Event) {}
	}
	switch mode := cfg.Callback.resolve(card); mode {
	case A2ACallbackInProcess:
		return &pushController{a2aController: base, handler: cfg.WebhookHandler, notifyPath: cfg.Callback.notifyPath()}, nil
	case A2ACallbackAPI:
		if cfg.Callback.APIURL == "" {
			return nil, fmt.Errorf("A2A agent %s: callback mode %q needs callback.api_url", cfg.Name, A2ACallbackAPI)
		}
		return &pushController{a2aController: base, pushURL: strings.TrimRight(cfg.Callback.APIURL, "/") + cfg.Callback.notifyPath()}, nil
	case A2ACallbackStream:
		return &streamController{a2aController: base, sink: sink}, nil
	case A2ACallbackPoll:
		interval := cfg.Callback.Interval
		if interval <= 0 {
			interval = DefaultA2APollInterval
		}
		return &pollController{a2aController: base, sink: sink, interval: interval}, nil
	default:
		return nil, fmt.Errorf("A2A agent %s: unknown callback mode %q (want %s, %s, %s, %s or %s)",
			cfg.Name, cfg.Callback.Mode, A2ACallbackAuto, A2ACallbackInProcess, A2ACallbackAPI, A2ACallbackStream, A2ACallbackPoll)
	}
}

// pushController starts tasks with message/send and registers a push
// notification URL per task, best-effort: a server that refuses the
// registration still runs the task, it just reports by polling. In
// in_process mode the URL is a loopback listener serving the host's webhook,
// started lazily on the first task start and closed by Stop; in api mode it
// is the api service's public URL and nothing listens locally.
type pushController struct {
	*a2aController
	pushURL    string
	notifyPath string
	handler    http.Handler

	mu  sync.Mutex
	ln  net.Listener
	srv *http.Server
}

// ensureListener starts the loopback webhook listener on first use and
// returns the URL to register as push URL. Without a handler (api mode)
// there is nothing to listen to.
func (c *pushController) ensureListener(ctx context.Context) string {
	if c.handler == nil || c.pushURL != "" {
		return c.pushURL
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pushURL != "" {
		return c.pushURL
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.logger.WarnContext(ctx, "A2A webhook listener failed; tasks run without callbacks", "error", err)
		return ""
	}
	c.srv = &http.Server{Handler: c.handler}
	go func() { _ = c.srv.Serve(ln) }()
	c.ln = ln
	c.pushURL = "http://" + ln.Addr().String() + c.notifyPath
	c.logger.InfoContext(ctx, "A2A webhook listening", "url", c.pushURL)
	return c.pushURL
}

// Stop implements common.Stopper: it closes the loopback listener, if one was
// started.
func (c *pushController) Stop(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.srv == nil {
		return nil
	}
	return c.srv.Shutdown(ctx)
}

func (c *pushController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	launch, err := c.a2aController.Start(ctx, name, ref, args)
	if err != nil {
		return nil, err
	}
	pushURL := c.ensureListener(ctx)
	if pushURL == "" {
		return launch, nil
	}
	if task, ok := launch.Response.(*a2a.Task); ok && task.ID != "" {
		pctx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		if _, perr := c.client.SetTaskPushConfig(pctx, &a2a.TaskPushConfig{
			TaskID: task.ID,
			Config: a2a.PushConfig{URL: pushURL},
		}); perr != nil {
			c.logger.WarnContext(ctx, "push notification registration failed; the task runs without callbacks", "task", ref.ID, "error", perr)
		}
	}
	return launch, nil
}

// pollController launches with message/send and then polls tasks/get on an
// interval until the task reaches a terminal state — for remotes that neither
// stream nor accept push registrations. It reports to the sink only when there
// is something to say: a terminal state, an input-required ask, or a changed
// status message; a steady state is not reported. Stop cancels the polling.
type pollController struct {
	*a2aController
	sink     A2AStreamSink
	interval time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
}

func (c *pollController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	launch, err := c.a2aController.Start(ctx, name, ref, args)
	if err != nil {
		return nil, err
	}
	externalRef := launch.ExternalRef
	// Seed the dedupe with the launch state, so the first poll does not
	// re-report it.
	lastState := a2a.TaskState("")
	if task, ok := launch.Response.(*a2a.Task); ok {
		lastState = task.Status.State
	}
	pctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()
	go func() {
		defer cancel()
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()
		var lastMsg string
		for {
			select {
			case <-pctx.Done():
				return
			case <-ticker.C:
			}
			task, err := c.client.GetTask(pctx, &a2a.TaskQueryParams{ID: a2a.TaskID(externalRef)})
			if err != nil {
				c.logger.WarnContext(pctx, "A2A poll failed", "task", ref.ID, "error", err)
				continue
			}
			state := task.Status.State
			msg := messageText(task.Status.Message)
			// Report only a terminal state or a change — a new ask or a new
			// notification message — not every steady tick.
			if !state.Terminal() && state == lastState && msg == lastMsg {
				continue
			}
			lastState, lastMsg = state, msg
			c.sink(pctx, ref, &a2a.TaskStatusUpdateEvent{
				TaskID:    task.ID,
				ContextID: task.ContextID,
				Status:    task.Status,
				Final:     state.Terminal(),
			})
			if state.Terminal() {
				return
			}
		}
	}()
	return launch, nil
}

// Stop implements common.Stopper: it cancels the polling goroutine.
func (c *pollController) Stop(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
	}
	return nil
}

// messageText extracts the text parts of an A2A message.
func messageText(m *a2a.Message) string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	for _, part := range m.Parts {
		if tp, ok := part.(a2a.TextPart); ok {
			b.WriteString(tp.Text)
		}
	}
	return b.String()
}

// streamController starts tasks with message/stream and hands every event to
// the sink in order until the final one; no callback URL is registered.
type streamController struct {
	*a2aController
	sink A2AStreamSink
}

func (c *streamController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	contextID, payload := a2aLaunchArgs(args)
	params := &a2a.MessageSendParams{Message: &a2a.Message{
		ID:        a2a.NewMessageID(),
		Role:      a2a.MessageRoleUser,
		ContextID: contextID,
		Parts:     a2aParts(payload),
	}}
	// The server assigns the A2A task ID; Start waits for the first event
	// so the launch can carry it as ExternalRef, and the stream runs on in
	// the background, as the controller contract requires.
	first := make(chan string, 1)
	go func() {
		sctx, cancel := context.WithTimeout(context.Background(), c.timeout*4)
		defer cancel()
		stream := c.client.SendStreamingMessage(sctx, params)
		for ev, err := range stream {
			if err != nil {
				c.logger.WarnContext(sctx, "A2A stream ended with an error", "task", ref.ID, "error", err)
				return
			}
			if task, ok := ev.(*a2a.Task); ok && task.ID != "" {
				select {
				case first <- string(task.ID):
				default:
				}
			}
			c.sink(sctx, ref, ev)
			if final, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && final.Final {
				return
			}
		}
	}()
	c.logger.DebugContext(ctx, "A2A task started (streaming)", "task", ref.ID)
	external := ref.ID
	select {
	case external = <-first:
	case <-time.After(c.timeout):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &common.TaskLaunch{ExternalRef: external}, nil
}

// A2ASource builds one remote A2A agent as a task source: the card's skills
// as kinds named "<name>/<skill>", plus the controller that starts and
// reaches them. The card is resolved while the source is built, so an
// unreachable agent fails the build rather than a run. Combine the result
// with other sources via CombineTaskSources and pass the pair to WithTasks.
// A2ASource builds one remote A2A agent as a task source. cache, when
// non-nil, serves the agent card without re-fetching within its TTL and falls
// back to a stale entry when the remote is unreachable.
func A2ASource(ctx context.Context, secrets common.SecretStore, cfg A2AConfig, cache *common.TTLCache[*a2a.AgentCard]) (TaskSourceResult, error) {
	return connectA2A(ctx, secrets, cfg, cache)
}

// connectA2A resolves the card and builds the task source over an a2a-go
// client speaking JSON-RPC.
func connectA2A(ctx context.Context, secrets common.SecretStore, cfg A2AConfig, cache *common.TTLCache[*a2a.AgentCard]) (TaskSourceResult, error) {
	// The build-time gate as in connectMCP: the card fetch runs under the
	// building actor's token; each RPC resolves the calling actor's.
	if _, err := resolveAuth(ctx, secrets, cfg.AuthKey); err != nil {
		return TaskSourceResult{}, err
	}
	if cfg.Name == "" {
		return TaskSourceResult{}, errors.New("an A2A agent needs a name")
	}
	if cfg.BaseURL == "" {
		return TaskSourceResult{}, fmt.Errorf("A2A agent %s names no base URL", cfg.Name)
	}
	logger := resolveLogger(ctx, cfg.Logger).With("component", "a2a", "agent", cfg.Name)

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

	// card holds the cached card, fresh or stale: a fresh one is used as
	// is, a stale one is re-fetched and only kept if the fetch fails.
	var card *a2a.AgentCard
	fresh := false
	key := cacheKey(baseURL, cfg.AuthKey)
	if cache != nil {
		card, fresh = cache.Get(key)
		if fresh {
			logger.InfoContext(ctx, "A2A agent card served from cache", "endpoint", baseURL)
		} else if card != nil {
			logger.WarnContext(ctx, "cached A2A agent card is stale, re-fetching", "endpoint", baseURL)
		}
	}
	if !fresh {
		resolver := agentcard.NewResolver(httpClient)
		var err error
		card, err = resolver.Resolve(ctx, baseURL)
		if err != nil {
			// Older agents publish the card at agent.json.
			card, err = resolver.Resolve(ctx, baseURL, agentcard.WithPath("/.well-known/agent.json"))
		}
		if err != nil {
			if card != nil {
				logger.WarnContext(ctx, "card fetch failed, serving the stale cached card", "error", err)
			} else {
				return TaskSourceResult{}, fmt.Errorf("fetch card of A2A agent %s: %w", cfg.Name, err)
			}
		} else if cache != nil {
			cache.Set(key, card)
		}
	}
	if card.URL == "" {
		card.URL = baseURL
	}
	if card.PreferredTransport == "" {
		card.PreferredTransport = a2a.TransportProtocolJSONRPC
	}

	prefix := cfg.Name + "/"
	kinds := make([]common.Task, 0, len(card.Skills))
	seen := map[string]bool{}
	for _, skill := range card.Skills {
		name := skill.ID
		if name == "" {
			name = skill.Name
		}
		if name == "" {
			continue
		}
		if seen[name] {
			return TaskSourceResult{}, fmt.Errorf("A2A agent %s: skill %q is listed twice on the card", cfg.Name, name)
		}
		seen[name] = true
		description := skill.Description
		if description == "" {
			description = card.Description
		}
		kinds = append(kinds, common.Task{
			Name:        prefix + name,
			Description: description,
			InputSchema: a2aLaunchSchema(),
		})
	}

	client, err := a2aclient.NewFromCard(ctx, card,
		a2aclient.WithConfig(a2aclient.Config{
			PreferredTransports: []a2a.TransportProtocol{a2a.TransportProtocolJSONRPC},
		}),
		a2aclient.WithJSONRPCTransport(httpClient),
	)
	if err != nil {
		return TaskSourceResult{}, fmt.Errorf("connect to A2A agent %s at %s: %w", cfg.Name, card.URL, err)
	}
	logger.InfoContext(ctx, "A2A agent card loaded", "skills", len(card.Skills), "endpoint", card.URL)

	controller, err := NewA2AController(client, cfg, card, timeout, logger)
	if err != nil {
		return TaskSourceResult{}, err
	}
	return TaskSourceResult{Prefix: cfg.Name, Tasks: common.NewTaskSet(kinds), Controller: controller}, nil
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

// a2aSource is one remote A2A agent as a TaskSource: the card's skills as the
// kind metadata, and a controller that speaks A2A through the SDK's client.
// a2aController starts remote tasks and reaches them. It is process-bound —
// it runs in the process that started the task — but holds no per-task state:
// the vendor task ID a server assigned lives in the log's launch-result event,
// and callers hand it back in the TaskAddress they read from the fold.
type a2aController struct {
	client  *a2aclient.Client
	timeout time.Duration
	logger  *slog.Logger
}

// Start sends the task's args as a message with the contextId from the
// launch envelope (empty starts a new context the server generates), so
// conversations the model continues share one context. It deliberately sends
// no A2A taskId: a server that does not know the ID refuses the message, and
// the server assigns the task's ID itself — the task object in the reply
// carries it and it becomes the launch's ExternalRef (our task ID is the
// fallback when the reply is a bare message).
func (c *a2aController) Start(ctx context.Context, name string, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	contextID, payload := a2aLaunchArgs(args)
	res, err := c.client.SendMessage(ctx, &a2a.MessageSendParams{Message: &a2a.Message{
		ID:        a2a.NewMessageID(),
		Role:      a2a.MessageRoleUser,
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

// Cancel asks the remote task to stop, addressed by the vendor task ID the
// launch recorded.
func (c *a2aController) Cancel(ctx context.Context, addr common.TaskAddress, reason string) error {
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
func (c *a2aController) ProvideInput(ctx context.Context, addr common.TaskAddress, requestID, input string) error {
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
