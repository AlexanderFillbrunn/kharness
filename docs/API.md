# API

The `api` module serves the harness over HTTP: agent definitions, sessions,
and conversations. It never runs the agent loop — a posted message is persisted
to the log and enqueued, and a worker (the `agent` module, e.g. via devchat or
its own cmd) picks it up. The Postgres event log (postgresinfra) is the source
of truth; Redis keeps the work queue, leases and cancellation hub.

Run it: `api/cmd/api` with `DATABASE_URL` (Postgres), `REDIS_URL` (queue and
token broker), optional `API_TOKEN` (bearer auth) and `ADDR` (default :8080).
`KHARNESS_STORE=mem` without `DATABASE_URL` runs single-process dev mode on the
in-memory store.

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

- `POST /api/v1/sessions` — `{agent, actor}` → session
- `GET /api/v1/sessions?agent=` — list; `GET /api/v1/sessions/{sid}`; `DELETE .../{sid}`

Messages and the log:

- `POST /api/v1/sessions/{sid}/messages` — `{content, arc?}` → opens the arc,
  persists `USER_MESSAGE`, enqueues the work item; `202 {message_id, arc_id, trigger_seq}`.
  With `Accept: text/event-stream` the response is the arc's stream (until the
  arc closes) instead of the JSON ack.
- `GET .../messages` — the session's user/assistant messages in log order
- `GET .../transcript?arc=` — the model-facing projection (per arc, or all arcs)
- `GET .../events?after=<seq>&limit=` — raw log pagination, `{events, next_seq}`
- `GET .../stream?after=<seq>&tokens=true|false&arc=` — SSE tail of the log:
  `event: log` (SSE `id` = seq, `Last-Event-ID` resumes), `event: token`,
  `event: message_start` / `event: message_end` (derived: first token of a
  message / empty end-mark token or the `ASSISTANT_MESSAGE` event), `: ping`
  heartbeats
- `POST .../cancel` — `{arc?, reason?}` → persists `CANCEL`, notifies the run,
  enqueues the arc

Interrupts (human-in-the-loop):

- `GET .../interrupts` — pending interrupts of the session
- `POST /api/v1/interrupts/{iid}/answer` — `{response, is_rejected?}` → persists
  `INTERRUPT_RESPONSE`, enqueues the held arc

Async tasks:

- `GET .../tasks` / `GET .../tasks/{tid}` — task list/detail (status, external_ref)
- `POST .../tasks/{tid}/cancel` — `{reason?}` → task-addressed `CANCEL`
- `POST .../tasks/{tid}/input` — `{request_id, input}` → validates the pending
  question's event ID, persists `ASYNC_TASK_INPUT_PROVIDED`, enqueues the
  waiting arc so the run forwards it to the runner

Out of scope here (later PRs): A2A serving (`/a2a/{agent}` JSON-RPC) and the
vendor webhook receiver (`/webhooks/{source}`).

## Streaming notes

Token deltas are ephemeral: the worker publishes `common.StreamToken`s to the
broker (Redis Pub/Sub `kharness:tokens:{session}`), the stream endpoint
forwards them, and nothing is persisted — the `ASSISTANT_MESSAGE` event is the
authoritative record. An empty `Content` token is the end-of-message mark.
