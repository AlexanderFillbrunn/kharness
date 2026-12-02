# API

The `api` module serves the harness over HTTP: agent definitions, sessions,
and conversations. It never runs the agent loop — a posted message is persisted
to the log and enqueued, and a worker (the `agent` module, e.g. via devchat or
its own cmd) picks it up. The Postgres event log (pginfra) is the source
of truth; Redis keeps the work queue, leases and cancellation hub.

Run it: `api/cmd/api` with `DATABASE_URL` (Postgres; or `KHARNESS_STORE=mem`
for the in-memory store), `REDIS_URL` (work queue, token broker, event hints —
required: this process only enqueues work, a worker process consumes it, and
without a queue no arc is ever run), optional `API_TOKEN` (bearer auth) and
`ADDR` (default :8080). Startup fails if `REDIS_URL` or the store is missing.

## Conventions

- All API routes are under `/api/v1`; `GET /healthz` is unauthenticated.
- Auth: `Authorization: Bearer <API_TOKEN>` when `API_TOKEN` is set.
- Bodies are JSON. Mutating endpoints return `202` with the persisted record's
  IDs/seq, or `200` for reads/updates.
- Errors are `{"error": "..."}` with a 4xx/5xx status.
- An arc is not a resource: a message opens one. `POST .../messages` with
  `arc` names the arc to open; empty mints one. Arcs remain the internal work
  unit (`ArcRef` in the queue, arc-guarded cancellation, per-arc projection).

## Endpoints

Agents (definitions; the worker resolves MCP/A2A sources into the live surface):

- `POST /api/v1/agents` — create `{name, description?, system_prompt?, config?}`
- `GET /api/v1/agents` — list; `GET /api/v1/agents/{agent}` — read
- `PATCH /api/v1/agents/{agent}` — update; `DELETE /api/v1/agents/{agent}`
- `GET /api/v1/agents/{agent}/surface` — the declared surface (config)

Sessions (one conversation with one agent):

- `POST /api/v1/sessions` — `{agent, actor, modes?}` → session (modes optional,
  defaults to the projection defaults; fixed for the session's lifetime)
- `GET /api/v1/sessions?agent=` — list; `GET /api/v1/sessions/{sid}`; `DELETE .../{sid}`

Messages and the log:

- `POST /api/v1/sessions/{sid}/messages` — `{content}` → the server mints the arc
  ID, persists `USER_MESSAGE`, enqueues the work item; `202 {message_id, arc_id, trigger_seq}`.
  With `Accept: text/event-stream` the response is the arc's stream (until the
  arc closes) instead of the JSON ack.
- `GET .../messages` — the session's user/assistant messages in log order
- `GET .../transcript?arc=` — the model-facing projection with the session's
  modes (per arc, or all arcs)
- `GET .../fold` — the session's whole fold (arcs, tasks, interrupts) in one read
- `GET .../events?after=<seq>&limit=` — raw log pagination, `{events, next_seq}`
- `GET .../stream?after=<seq>&tokens=true|false&arc=` — SSE tail of the log:
  `event: log` (SSE `id` = seq, `Last-Event-ID` resumes), `event: token`,
  `event: message_start` / `event: message_end` (derived: first token of a
  message / end-mark token (`end:true`, empty content) or the `ASSISTANT_MESSAGE` event), `: ping`
  heartbeats
- `POST .../cancel` — `{arc?, reason?}` → persists `CANCEL`, notifies the run,
  enqueues the arc

Interrupts (human-in-the-loop):

- `GET .../interrupts` — pending interrupts of the session
- `POST /api/v1/sessions/{sid}/interrupts/{iid}/answer` — `{response, is_rejected?}` →
  persists `INTERRUPT_RESPONSE`, enqueues the held arc

Async tasks:

- `GET .../tasks` / `GET .../tasks/{tid}` — task list/detail (status, external_ref)
- `POST .../tasks/{tid}/cancel` — `{reason?}` → task-addressed `CANCEL`
- `POST .../tasks/{tid}/input` — `{request_id, input}` → validates the pending
  question's event ID, persists `ASYNC_TASK_INPUT_PROVIDED`, enqueues the
  waiting arc so the run forwards it to the runner

Out of scope here (later PRs): A2A serving (`/a2a/{agent}` JSON-RPC) and the
vendor webhook receiver (`/webhooks/{source}`).

## Streaming notes

The stream never polls. It reads the log once on connect, then wakes only on
two channels, plus a 15s `: ping` keepalive that carries no query:

- **Event hints**: every write goes through a persistor wrapped with
  `common.PublishEvents(store, common.HintSink(hints))`, which publishes
  `common.EventHint{session_id, last_seq}` to `kharness:events:{session}`
  (Redis Pub/Sub). The stream then does one paged read
  (`ReadOptions{After: last, Limit: 500}`, an indexed range scan on the
  `(session_id, seq)` primary key) and frames the new events as `event: log`
  with the SSE `id` = seq. `Last-Event-ID` resumes on reconnect.
- **Tokens**: the worker publishes `common.StreamToken`s to
  `kharness:tokens:{session}` via `common.BrokerTokenSink(broker)`; the stream
  forwards them as `event: token` with derived `message_start` /
  `message_end` frames.

Both brokers hold ONE psubscribe connection per process and demux by channel
in memory, so connections scale with processes, not sessions. Hints and
tokens are ephemeral signals by design: a lost hint costs latency only,
because the reader recovers by reading `seq > last` from the log (on
reconnect, or via `GET /events?after=`); a lost token is recovered from the
`ASSISTANT_MESSAGE` event. The end-of-message mark is a token with `End` set
(`end:true` in JSON, omitted when false) and empty `Content` — it records that
the stream ended, nothing about persistence.

## Wiring it yourself (library use)

Every module takes interfaces from `proto`, so a host plugs in its own
plumbing:

```go
store, _ := pginfra.New(ctx, dsn)                    // or redisinfra, or your own common.EventPersistor
rc := redis.NewClient(opt)
hints := redisinfra.NewRedisEventHints(rc)           // common.EventHintBroker
tokens := redisinfra.NewRedisTokenBroker(rc)         // common.TokenBroker

persistor := common.PublishEvents(store, common.HintSink(hints)) // writes announce themselves
worker := agent.NewArcWorker(..., agent.WithTokenSink(common.BrokerTokenSink(tokens)))

srv := &api.Server{
    Persistor: persistor, Source: store,
    Enqueuer: redisinfra.NewRedisWorkQueue(rc),      // common.WorkEnqueuer
    Cancels: redisinfra.NewRedisCancels(rc),
    Broker: tokens, Hints: hints, Catalog: catalog,
}
```

`cmd/api/main.go` is exactly this wiring with env vars. Swap any piece: the
agent never imports an infra module, and `ingress` writes only through
`common.EventPersistor` / `common.WorkEnqueuer`.
