// Package webhooks is the generic webhook delivery core shared by the agent's
// run hooks (agent/pkg/agent) and the catalog's lifecycle hooks
// (catalog/pkg/catalog): a Dispatcher POSTs JSON envelopes to per-event URLs,
// synchronously (deciding) or queued asynchronously (notifying), with HMAC
// signing, retries with backoff, a circuit breaker per URL and a bounded
// queue that drops the newest delivery, logged, when full. Unlike the rest of
// proto it logs — delivery failures and drops go to Config.Logger (nil means
// slog.Default()); it never logs payload contents, only URL, status, attempt.
package webhooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// WithDispatcher turns an agent's hook points into webhook calls. Every hook
// firing is delivered as a JSON POST to a configured URL — one URL for all
// events, or one URL per event — with per-event overrides of every delivery
// knob. See docs/WEBHOOKS.md for the wire format.
//
// Two delivery modes. Async deliveries are queued and sent by background
// workers, never block a run and never fail it: this is the only mode for
// the info-only After* hooks by default, and the only thing an async Before*
// hook can do is notify — the decision passes through. Sync deliveries are
// POSTed inline with the run's context and their reply body is decoded into
// the hook's result type, so a webhook can decide (block, ask, answer,
// refuse) — the default for the Before* hooks. A sync failure follows the
// configured FailPolicy: FailClosed fails the step, as a hook error does;
// FailOpen lets the step proceed.
//
// Every delivery carries an id (the idempotency key), a per-dispatcher
// sequence number and the attempt number, and is signed with HMAC-SHA256
// where a secret is configured. Retries follow 5xx, 429, 408 and transport
// errors with exponential backoff and jitter, honoring Retry-After; other
// 4xx are permanent. A circuit breaker per URL stops the calls to an
// endpoint that keeps failing. The queue is bounded and drops the newest
// delivery, logged, when full — a run is never stalled by a webhook.

// DeliveryMode says how one event is delivered.
type DeliveryMode int

const (
	// DeliveryAuto inherits: the global Mode where set, else sync for the
	// Before* hooks and async for the After* hooks.
	DeliveryAuto DeliveryMode = iota
	// DeliverySync POSTs inline with the run's context and waits for the
	// reply. For Before* hooks the reply body is decoded into the hook's
	// result; for After* hooks the reply is read and discarded.
	DeliverySync
	// DeliveryAsync queues the delivery for the background workers and
	// returns immediately. The reply is never awaited: for Before* hooks
	// the decision passes through, for After* hooks there is none to make.
	DeliveryAsync
)

// FailPolicy says what a failing sync Before* webhook does to the step.
type FailPolicy int

const (
	// FailAuto inherits: the global FailPolicy where set, else FailClosed.
	FailAuto FailPolicy = iota
	// FailClosed fails the step, exactly as an erroring hook does.
	FailClosed
	// FailOpen logs the failure and lets the step proceed.
	FailOpen
)

// Event names one hook point on the wire, and keys Config.Events.
type Event string

const (
	EventRunBefore               Event = "run.before"
	EventRunAfter                Event = "run.after"
	EventAssistantBefore         Event = "assistant.before"
	EventAssistantAfter          Event = "assistant.after"
	EventToolCallBefore          Event = "tool_call.before"
	EventToolCallAfter           Event = "tool_call.after"
	EventTaskStartBefore         Event = "task.start.before"
	EventTaskCancelBefore        Event = "task.cancel.before"
	EventTaskInputBefore         Event = "task.input.before"
	EventTaskResultAfter         Event = "task.result.after"
	EventTaskEventAfter          Event = "task.event.after"
	EventSkillLoadBefore         Event = "skill.load.before"
	EventSkillLoadAfter          Event = "skill.load.after"
	EventInterruptBefore         Event = "interrupt.before"
	EventInterruptAfter          Event = "interrupt.after"
	EventInterruptResponseBefore Event = "interrupt_response.before"
	EventInterruptResponseAfter  Event = "interrupt_response.after"
	EventArcClosedAfter          Event = "arc.closed.after"
)

// Defaults applied where a DeliveryConfig field is zero. Negative disables:
// MaxRetries below zero means a single attempt, MaxPayloadBytes below zero
// means no cap.
const (
	DefaultWebhookTimeout    = 10 * time.Second
	DefaultWebhookMaxRetries = 4
	DefaultWebhookBackoffMin = 500 * time.Millisecond
	DefaultWebhookBackoffMax = 30 * time.Second
	DefaultWebhookWorkers    = 4
	DefaultWebhookQueueSize  = 1024
	DefaultMaxPayloadBytes   = 1 << 20
	webhookUserAgent         = "kharness-webhooks/1.0"
	maxResponseBodyBytes     = 1 << 20
	breakerFailureThreshold  = 5
	breakerCooldown          = 30 * time.Second
)

// DeliveryConfig is the settings of one delivery: the global defaults when
// embedded in Config, or a per-event override as a Config.Events
// value. A zero field inherits from the parent, then falls back to a default.
type DeliveryConfig struct {
	// URL is where the event is POSTed. Empty inherits the parent URL; an
	// event with no URL anywhere is not delivered.
	URL string `yaml:"url"`

	// Mode is how the event is delivered. DeliveryAuto inherits.
	Mode DeliveryMode `yaml:"mode"`

	// Secret signs the request body: X-Webhook-Signature carries
	// "t=<unix>,v1=<hex hmac-sha256 of "t.body">" and X-Webhook-Timestamp the
	// t. Empty inherits; a receiver should treat an unsigned request as
	// untrusted where a secret is configured.
	Secret string `yaml:"secret"`

	// Headers are added to every request of this event. Non-nil replaces the
	// parent map wholesale, so per-event headers do not inherit key by key.
	Headers map[string]string `yaml:"headers"`

	// Timeout bounds one attempt, connection included.
	Timeout time.Duration `yaml:"timeout"`

	// MaxRetries is how many times a failed attempt is retried. Zero means
	// DefaultWebhookMaxRetries, negative means no retries.
	MaxRetries int `yaml:"max_retries"`

	// BackoffMin and BackoffMax bound the exponential backoff between
	// attempts; the actual sleep is uniform in [0, min(max, min*2^(n-1))].
	BackoffMin time.Duration `yaml:"backoff_min"`
	BackoffMax time.Duration `yaml:"backoff_max"`

	// FailPolicy governs a failing sync Before* delivery. FailAuto inherits;
	// the top-level default is FailClosed.
	FailPolicy FailPolicy `yaml:"fail_policy"`

	// MaxPayloadBytes caps the marshaled data of one envelope; a larger
	// payload is replaced by a truncation marker. Zero means
	// DefaultMaxPayloadBytes, negative means no cap.
	MaxPayloadBytes int `yaml:"max_payload_bytes"`

	// Redact shapes the payload before it is marshaled — to strip fields a
	// receiver must not see, like the transcript in assistant.before. Nil
	// inherits, then delivers the view as marshaled.
	Redact func(event Event, data any) any `yaml:"-"`

	// Disabled suppresses the event even where a URL would deliver it. Only
	// valid inside Events; an error at the top level.
	Disabled bool `yaml:"disabled"`
}

// Config is what NewDispatcher takes: the global DeliveryConfig, the
// per-event overrides, and the process-level knobs, which by construction
// cannot appear inside an Events entry.
type Config struct {
	DeliveryConfig

	// Events overrides the global delivery settings per event name. Keys are
	// validated against the known event names, so a typo is a construction
	// error rather than silently undelivered traffic.
	Events map[Event]DeliveryConfig `yaml:"events"`

	// AllowInsecure permits http:// URLs, for tests. The default requires
	// https everywhere, including per-event URLs.
	AllowInsecure bool `yaml:"allow_insecure"`

	// HTTPClient sends the requests. Nil builds a client with the default
	// transport; per-attempt timeouts come from the context, so a client
	// Timeout only tightens them.
	HTTPClient *http.Client `yaml:"-"`

	// Logger receives drops and permanent failures. Nil means the hook
	// context's logger where one is carried (LoggerFromCtx / LoggerFrom),
	// else slog.Default().
	Logger *slog.Logger `yaml:"-"`

	// LoggerFromCtx extracts the caller's logger from a hook's context, the
	// way agent.LoggerFrom does for run contexts. Nil means LoggerFrom.
	LoggerFromCtx func(context.Context) *slog.Logger `yaml:"-"`

	// Workers is how many background workers drain the queue. They start
	// lazily, on the first async delivery — a webhook setup that only ever
	// delivers synchronously spawns none. Zero means DefaultWebhookWorkers.
	Workers int `yaml:"workers"`

	// QueueSize bounds the async queue. A full queue drops the newest
	// delivery, logged. Zero means DefaultWebhookQueueSize.
	QueueSize int `yaml:"queue_size"`
}

// resolvedDelivery is one event's DeliveryConfig with every override applied
// and every default filled in.
type resolvedDelivery struct {
	event      Event
	url        string
	mode       DeliveryMode
	secret     string
	headers    map[string]string
	timeout    time.Duration
	maxRetries int
	backoffMin time.Duration
	backoffMax time.Duration
	failPolicy FailPolicy
	maxPayload int
	redact     func(Event, any) any
}

// Dispatcher is a webhook dispatcher: the queue, the workers, the circuit
// breakers and the HTTP client the hook adapters share. NewDispatcher builds
// it, WithDispatcher attaches it to an agent, Close drains and stops it.
type Dispatcher struct {
	cfg      Config
	client   *http.Client
	logger   *slog.Logger
	workers  int
	queue    chan delivery
	quit     chan struct{}
	baseCtx  context.Context
	cancel   context.CancelFunc
	breakers map[string]*circuitBreaker

	// breaker tuning, fields rather than constants so tests can shrink them.
	breakerThreshold int
	breakerCooldown  time.Duration

	mu      sync.Mutex
	started bool
	closed  bool
	wg      sync.WaitGroup

	seq     atomic.Int64
	dropped atomic.Int64
}

// NewDispatcher validates the config and builds the dispatcher. It starts no
// workers; they begin on the first async delivery and stop at Close.
func New(cfg Config) (*Dispatcher, error) {
	if cfg.Disabled {
		return nil, errors.New("webhooks: Disabled is only valid per event, not at the top level")
	}
	if cfg.URL != "" {
		if err := validateWebhookURL(cfg.URL, cfg.AllowInsecure); err != nil {
			return nil, fmt.Errorf("webhooks: URL: %w", err)
		}
	}
	target := cfg.URL != ""
	// The core is event-agnostic: any event name is a valid key, consumers
	// (agent.NewWebhooks, catalog.NewWebhooks) validate their own vocabularies.
	for ev, over := range cfg.Events {
		if over.URL != "" {
			if err := validateWebhookURL(over.URL, cfg.AllowInsecure); err != nil {
				return nil, fmt.Errorf("webhooks: event %s: %w", ev, err)
			}
			target = true
		}
	}
	if !target {
		return nil, errors.New("webhooks: no URL configured, neither global nor per event")
	}
	if cfg.BackoffMin < 0 || cfg.BackoffMax < 0 {
		return nil, errors.New("webhooks: backoff bounds must not be negative")
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = DefaultWebhookWorkers
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = DefaultWebhookQueueSize
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{}
	}
	w := &Dispatcher{
		cfg:              cfg,
		client:           client,
		logger:           cfg.Logger,
		workers:          workers,
		queue:            make(chan delivery, queueSize),
		quit:             make(chan struct{}),
		breakers:         map[string]*circuitBreaker{},
		breakerThreshold: breakerFailureThreshold,
		breakerCooldown:  breakerCooldown,
	}
	w.baseCtx, w.cancel = context.WithCancel(context.Background())
	return w, nil
}

// Close stops accepting deliveries, drains the queue and waits for the
// workers and their in-flight requests, bounded by ctx: on its deadline the
// in-flight requests are canceled and Close returns the ctx error while the
// workers finish in the background. It is idempotent and safe to call on a
// dispatcher that never delivered anything.
func (w *Dispatcher) Close(ctx context.Context) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.quit)
	w.mu.Unlock()

	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
		w.cancel()
		return nil
	case <-ctx.Done():
		w.cancel()
		return ctx.Err()
	}
}

// Dropped is how many async deliveries were dropped — queue full or
// dispatcher closed — rather than sent.
func (w *Dispatcher) Dropped() int64 { return w.dropped.Load() }

// SyncHandler wraps a hook whose result can come from the webhook: sync mode
// POSTs inline and decodes the reply into Res, async mode notifies and passes
// through with allow. allow is the result where no decision comes back —
// async mode, an empty reply body, or FailOpen. auto is the mode
// DeliveryAuto resolves to for this hook point. No URL for the event yields a
// nil hook.
func SyncHandler[Req, Res any](w *Dispatcher, event Event, allow Res, auto DeliveryMode) func(context.Context, Req) (Res, error) {
	rd := w.resolve(event, auto)
	if rd.url == "" {
		return nil
	}
	return func(ctx context.Context, req Req) (Res, error) {
		if rd.mode == DeliveryAsync {
			w.notify(ctx, event, rd, req)
			return allow, nil
		}
		body, err := w.callSync(ctx, rd, event, req)
		if err == nil {
			out, derr := decodeReply(event, body, allow)
			if derr == nil {
				return out, nil
			}
			err = derr
		}
		if rd.failPolicy == FailOpen {
			w.logf(ctx, "the %s webhook failed, failing open: %v", event, err)
			return allow, nil
		}
		return allow, fmt.Errorf("the %s webhook failed: %w", event, err)
	}
}

// AsyncHandler wraps a hook that returns nothing: the webhook is notified of
// every firing — queued async by default, or inline in sync mode — and a sync
// failure is only logged: an info hook can never fail the caller. No URL for
// the event yields a nil hook.
func AsyncHandler[Req any](w *Dispatcher, event Event) func(context.Context, Req) {
	rd := w.resolve(event, DeliveryAsync)
	if rd.url == "" {
		return nil
	}
	return func(ctx context.Context, req Req) {
		if rd.mode == DeliveryAsync {
			w.notify(ctx, event, rd, req)
			return
		}
		if _, err := w.callSync(ctx, rd, event, req); err != nil {
			w.logf(ctx, "the %s webhook failed: %v", event, err)
		}
	}
}

// decodeReply unmarshals a sync webhook's reply body into the hook's result
// type. An empty or null body yields allow.
func decodeReply[Res any](event Event, body []byte, allow Res) (Res, error) {
	if len(body) == 0 || string(body) == "null" {
		return allow, nil
	}
	var out Res
	if err := json.Unmarshal(body, &out); err != nil {
		return allow, fmt.Errorf("the %s webhook returned an undecodable reply: %w", event, err)
	}
	return out, nil
}

// Resolve applies the per-event override and the defaults to the global
// DeliveryConfig and returns the resolved delivery. auto is what
// DeliveryAuto resolves to for this hook point.
func (w *Dispatcher) Resolve(event Event, auto DeliveryMode) resolvedDelivery {
	return w.resolve(event, auto)
}

// resolve applies the per-event override and the defaults to the global
// DeliveryConfig. auto is what DeliveryAuto resolves to for this hook point.
func (w *Dispatcher) resolve(event Event, auto DeliveryMode) resolvedDelivery {
	base := w.cfg.DeliveryConfig
	over, ok := w.cfg.Events[event]

	rd := resolvedDelivery{
		event:      event,
		url:        base.URL,
		mode:       base.Mode,
		secret:     base.Secret,
		headers:    base.Headers,
		timeout:    base.Timeout,
		maxRetries: base.MaxRetries,
		backoffMin: base.BackoffMin,
		backoffMax: base.BackoffMax,
		failPolicy: base.FailPolicy,
		maxPayload: base.MaxPayloadBytes,
		redact:     base.Redact,
	}
	if ok {
		switch {
		case over.Disabled:
			rd.url = ""
		case over.URL != "":
			rd.url = over.URL
		}
		if over.Mode != DeliveryAuto {
			rd.mode = over.Mode
		}
		if over.Secret != "" {
			rd.secret = over.Secret
		}
		if over.Headers != nil {
			rd.headers = over.Headers
		}
		if over.Timeout != 0 {
			rd.timeout = over.Timeout
		}
		if over.MaxRetries != 0 {
			rd.maxRetries = over.MaxRetries
		}
		if over.BackoffMin != 0 {
			rd.backoffMin = over.BackoffMin
		}
		if over.BackoffMax != 0 {
			rd.backoffMax = over.BackoffMax
		}
		if over.FailPolicy != FailAuto {
			rd.failPolicy = over.FailPolicy
		}
		if over.MaxPayloadBytes != 0 {
			rd.maxPayload = over.MaxPayloadBytes
		}
		if over.Redact != nil {
			rd.redact = over.Redact
		}
	}
	if rd.mode == DeliveryAuto {
		rd.mode = auto
	}
	if rd.failPolicy == FailAuto {
		rd.failPolicy = FailClosed
	}
	if rd.timeout <= 0 {
		rd.timeout = DefaultWebhookTimeout
	}
	if rd.maxRetries < 0 {
		rd.maxRetries = 0
	} else if rd.maxRetries == 0 {
		rd.maxRetries = DefaultWebhookMaxRetries
	}
	if rd.backoffMin <= 0 {
		rd.backoffMin = DefaultWebhookBackoffMin
	}
	if rd.backoffMax <= 0 {
		rd.backoffMax = DefaultWebhookBackoffMax
	}
	if rd.backoffMin > rd.backoffMax {
		rd.backoffMin = rd.backoffMax
	}
	if rd.maxPayload == 0 {
		rd.maxPayload = DefaultMaxPayloadBytes
	}
	return rd
}

// delivery is one queued async dispatch: the event, its resolved settings and
// the marshaled payload data, ready to be wrapped in an envelope per attempt.
type delivery struct {
	id    string
	event Event
	seq   int64
	rd    resolvedDelivery
	data  []byte

	// log is the logger the delivery was queued with: the run's when the
	// firing hook's context carried one, else the dispatcher's own.
	log *slog.Logger
}

// envelope is the body of every POST. ID is the idempotency key a
// receiver dedupes retries on; Seq orders deliveries of one dispatcher.
type envelope struct {
	ID        string          `json:"id"`
	Event     Event           `json:"event"`
	Timestamp time.Time       `json:"timestamp"`
	Seq       int64           `json:"seq"`
	Attempt   int             `json:"attempt"`
	Data      json.RawMessage `json:"data"`
}

// notify queues one async delivery. It never blocks: a full queue or a closed
// dispatcher drops the delivery and counts it in Dropped. The delivery
// carries the logger of the context it was queued from, so the worker logs to
// the run's logger where the dispatcher has none of its own.
func (w *Dispatcher) notify(ctx context.Context, event Event, rd resolvedDelivery, data any) {
	if rd.url == "" {
		return
	}
	log := w.loggerFor(ctx)
	raw, ok := w.marshalData(ctx, rd, event, data)
	if !ok {
		return
	}
	d := delivery{id: common.NewEventID(), event: event, seq: w.seq.Add(1), rd: rd, data: raw, log: log}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.dropped.Add(1)
		w.logf(ctx, "webhook %s: dispatcher closed, delivery %s dropped", event, d.id)
		return
	}
	w.ensureStartedLocked()
	select {
	case w.queue <- d:
	default:
		w.mu.Unlock()
		w.dropped.Add(1)
		w.logf(ctx, "webhook %s: queue full, delivery %s dropped", event, d.id)
		return
	}
	w.mu.Unlock()
}

// callSync delivers one event inline with ctx and returns the reply body of
// the first 2xx response. Retries, backoff and the circuit breaker apply.
func (w *Dispatcher) callSync(ctx context.Context, rd resolvedDelivery, event Event, data any) ([]byte, error) {
	raw, ok := w.marshalData(ctx, rd, event, data)
	if !ok {
		return nil, fmt.Errorf("the %s payload does not marshal", event)
	}
	br := w.breakerFor(rd.url)
	if !br.allow() {
		return nil, errBreakerOpen
	}
	id := common.NewEventID()
	seq := w.seq.Add(1)
	attempts := rd.maxRetries + 1
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		status, body, retryAfter, err := w.attempt(ctx, rd, id, event, seq, attempt, raw)
		if err == nil && status >= 200 && status < 300 {
			br.recordSuccess()
			return body, nil
		}
		br.recordFailure()
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("status %d", status)
		}
		if !retryable(status, err) || attempt == attempts {
			break
		}
		if !sleepCtx(ctx, sleepFor(rd, attempt, retryAfter)) {
			return nil, ctx.Err()
		}
	}
	return nil, lastErr
}

// marshalData redacts and marshals one payload, enforcing the size cap by
// replacing an oversized payload with a truncation marker.
func (w *Dispatcher) marshalData(ctx context.Context, rd resolvedDelivery, event Event, data any) ([]byte, bool) {
	if rd.redact != nil {
		data = rd.redact(event, data)
	}
	raw, err := json.Marshal(data)
	if err != nil {
		w.logf(ctx, "webhook %s: payload does not marshal: %v", event, err)
		return nil, false
	}
	if rd.maxPayload > 0 && len(raw) > rd.maxPayload {
		w.logf(ctx, "webhook %s: payload of %d bytes exceeds the cap of %d, truncating", event, len(raw), rd.maxPayload)
		raw, _ = json.Marshal(map[string]any{"truncated": true, "original_bytes": len(raw)})
	}
	return raw, true
}

// ensureStartedLocked starts the workers once, on the first async delivery.
// Callers hold w.mu.
func (w *Dispatcher) ensureStartedLocked() {
	if w.started {
		return
	}
	w.started = true
	for i := 0; i < w.workers; i++ {
		w.wg.Add(1)
		go w.worker()
	}
}

// worker drains the queue until the dispatcher is closed and the queue empty.
func (w *Dispatcher) worker() {
	defer w.wg.Done()
	for {
		w.mu.Lock()
		done := w.closed && len(w.queue) == 0
		w.mu.Unlock()
		if done {
			return
		}
		select {
		case d := <-w.queue:
			w.process(d)
		case <-w.quit:
			// Loop around: the check above exits once the queue is drained.
		}
	}
}

// process delivers one queued event with retries, backoff and the circuit
// breaker. Failures are logged, never propagated: async delivery is
// fire-and-forget.
func (w *Dispatcher) process(d delivery) {
	rd := d.rd
	l := d.log
	if l == nil {
		l = slog.Default()
	}
	l.Debug("delivering webhook", "event", string(d.event), "delivery", d.id, "mode", rd.mode)
	br := w.breakerFor(rd.url)
	if !br.allow() {
		w.dropped.Add(1)
		logfDelivery(w.baseCtx, l, "webhook %s: circuit open for %s, delivery %s dropped", d.event, rd.url, d.id)
		return
	}
	attempts := rd.maxRetries + 1
	for attempt := 1; attempt <= attempts; attempt++ {
		status, _, retryAfter, err := w.attempt(w.baseCtx, rd, d.id, d.event, d.seq, attempt, d.data)
		if err == nil && status >= 200 && status < 300 {
			br.recordSuccess()
			l.Debug("webhook delivered", "event", string(d.event), "delivery", d.id, "attempt", attempt, "status", status)
			return
		}
		br.recordFailure()
		if !retryable(status, err) || attempt == attempts {
			w.dropped.Add(1)
			logfDelivery(w.baseCtx, l, "webhook %s: giving up on delivery %s after %d attempt(s), status %d, err %v", d.event, d.id, attempt, status, err)
			return
		}
		if !sleepCtx(w.baseCtx, sleepFor(rd, attempt, retryAfter)) {
			return
		}
	}
}

// attempt builds the envelope, marshals it and sends one HTTP request. It
// returns the status, the reply body (2xx only) and a Retry-After hint.
func (w *Dispatcher) attempt(ctx context.Context, rd resolvedDelivery, id string, event Event, seq int64, n int, raw []byte) (status int, respBody []byte, retryAfter time.Duration, err error) {
	ts := time.Now().UTC()
	env := envelope{ID: id, Event: event, Timestamp: ts, Seq: seq, Attempt: n, Data: json.RawMessage(raw)}
	body, err := json.Marshal(env)
	if err != nil {
		return 0, nil, 0, err
	}
	actx, cancel := context.WithTimeout(ctx, rd.timeout)
	defer cancel()
	return w.send(actx, rd, id, event, n, ts, body)
}

// send issues one POST with the envelope body, the configured headers and the
// signature, and drains the response so the connection can be reused.
func (w *Dispatcher) send(ctx context.Context, rd resolvedDelivery, id string, event Event, n int, ts time.Time, body []byte) (status int, respBody []byte, retryAfter time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rd.url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", webhookUserAgent)
	req.Header.Set("X-Webhook-ID", id)
	req.Header.Set("X-Webhook-Event", string(event))
	req.Header.Set("X-Webhook-Attempt", strconv.Itoa(n))
	for k, v := range rd.headers {
		req.Header.Set(k, v)
	}
	if rd.secret != "" {
		mac := hmac.New(sha256.New, []byte(rd.secret))
		fmt.Fprintf(mac, "%d.", ts.Unix())
		mac.Write(body)
		req.Header.Set("X-Webhook-Timestamp", strconv.FormatInt(ts.Unix(), 10))
		req.Header.Set("X-Webhook-Signature", fmt.Sprintf("t=%d,v1=%s", ts.Unix(), hex.EncodeToString(mac.Sum(nil))))
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		respBody, err = io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))
		return resp.StatusCode, respBody, 0, err
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyBytes))
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	return resp.StatusCode, nil, retryAfter, nil
}

// retryable reports whether a failed attempt is worth retrying: transport
// errors, 408, 429 and 5xx are; other 4xx are permanent.
func retryable(status int, err error) bool {
	if err != nil {
		return true
	}
	return status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
}

// sleepFor picks the wait before the next attempt: Retry-After where the
// server sent one (capped at backoffMax), else the jittered backoff.
func sleepFor(rd resolvedDelivery, attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		if retryAfter > rd.backoffMax {
			return rd.backoffMax
		}
		return retryAfter
	}
	return rd.backoff(attempt)
}

// backoff is the full-jitter exponential backoff for one attempt.
func (rd resolvedDelivery) backoff(attempt int) time.Duration {
	d := rd.backoffMin
	for i := 1; i < attempt && d < rd.backoffMax; i++ {
		d *= 2
	}
	if d > rd.backoffMax || d <= 0 {
		d = rd.backoffMax
	}
	return time.Duration(rand.Int64N(int64(d)))
}

// sleepCtx sleeps for d, reporting whether the sleep completed before ctx ended.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// parseRetryAfter reads a Retry-After header, in seconds or as an HTTP date.
func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		return time.Until(t)
	}
	return 0
}

// breakerFor returns the circuit breaker of one endpoint URL, creating it on
// first use: events sharing a URL share a breaker.
func (w *Dispatcher) breakerFor(rawURL string) *circuitBreaker {
	w.mu.Lock()
	defer w.mu.Unlock()
	b, ok := w.breakers[rawURL]
	if !ok {
		b = w.newBreaker()
		w.breakers[rawURL] = b
	}
	return b
}

var errBreakerOpen = errors.New("the webhook circuit breaker is open")

// circuitBreaker stops the calls to an endpoint that keeps failing: after
// threshold consecutive failed attempts it opens for a cooldown, failing
// fast; then one probe is let through, and its result closes or reopens it.
type circuitBreaker struct {
	mu        sync.Mutex
	failures  int
	openedAt  time.Time
	probing   bool
	threshold int
	cooldown  time.Duration
}

func (b *circuitBreaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.openedAt.IsZero() {
		return true
	}
	if time.Since(b.openedAt) < b.cooldown {
		return false
	}
	if b.probing {
		return false
	}
	b.probing = true
	return true
}

func (b *circuitBreaker) recordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.openedAt = time.Time{}
	b.probing = false
}

func (b *circuitBreaker) recordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	b.probing = false
	if b.failures >= b.threshold {
		b.openedAt = time.Now()
	}
}

// thresholdAndCooldown wires the dispatcher's tuning into a new breaker.
func (w *Dispatcher) newBreaker() *circuitBreaker {
	return &circuitBreaker{threshold: w.breakerThreshold, cooldown: w.breakerCooldown}
}

// loggerCtxKey carries the caller's logger on a hook's context.
type loggerCtxKey struct{}

// ContextWithLogger returns ctx carrying l, so deliveries queued from a hook
// log to the caller's logger.
func ContextWithLogger(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerCtxKey{}, l)
}

// LoggerFrom returns the logger carried on ctx, if any.
func LoggerFrom(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerCtxKey{}).(*slog.Logger); ok {
		return l
	}
	return nil
}

// loggerFor picks the logger a delivery logs to: the dispatcher's own where
// Config.Logger set one, then the run's logger carried on the hook's
// context (tagged as a webhook), then the process default. A dispatcher
// plugged in through the hooks alone has no other way to reach the agent's
// logger.
func (w *Dispatcher) loggerFor(ctx context.Context) *slog.Logger {
	if w.logger != nil {
		return w.logger
	}
	fromCtx := w.cfg.LoggerFromCtx
	if fromCtx == nil {
		fromCtx = LoggerFrom
	}
	if l := fromCtx(ctx); l != nil {
		return l.With("component", "webhooks")
	}
	return slog.Default()
}

// logf logs a drop or failure at Warn on the logger the context calls for.
func (w *Dispatcher) logf(ctx context.Context, format string, args ...any) {
	w.loggerFor(ctx).WarnContext(ctx, fmt.Sprintf(format, args...))
}

// logfDelivery logs a drop or failure of one queued delivery at Warn, on the
// logger the delivery was queued with.
func logfDelivery(ctx context.Context, l *slog.Logger, format string, args ...any) {
	l.WarnContext(ctx, fmt.Sprintf(format, args...))
}

// validateWebhookURL requires an absolute URL with a host, https unless
// insecure is allowed.
func validateWebhookURL(raw string, allowInsecure bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Host == "" {
		return errors.New("no host")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if allowInsecure {
			return nil
		}
		return errors.New("http is not allowed unless AllowInsecure is set")
	default:
		return fmt.Errorf("scheme %q is not supported, want https", u.Scheme)
	}
}
