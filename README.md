Kharness
========

Kharness is a Go framework for running AI agents as durable, auditable
conversations. Underneath, it is a set of small blocks — a log, a queue,
leases, tools, model access — that you assemble into an agent, from ready-made
pieces or your own. You define an agent once (its prompt, its model, skills,
the tools it may call) and run sessions with it wherever you need:
behind a REST API, in a terminal, as a batch job, or embedded in your
own program. Everything that happens is recorded.

Every session is an append-only event log: messages, tool calls, approvals,
cancellations, errors. The agent's state is derived from the log rather than
stored separately, and the model's view of the conversation is computed from
it. Because nothing is kept besides the log, a session can be replayed,
resumed after a crash, or audited event by event, and what the model saw at
any point is exactly what was recorded.

Features
--------

- **Sessions and runs.** A session is one conversation with one agent; each
  piece of work in it is a run. Runs can continue in the background, be
  cancelled on their own, and be picked up again later.
- **Background tasks and human approval.** An agent can start a task that runs
  beside the conversation and reports back into it, and can hold a tool call
  for a human to approve or refuse. The answer is recorded like anything else.
- **Agent definitions.** An agent is declared once (system prompt, model, tool
  surface) and reused across sessions.
- **Tools.** Agents call local tools as well as tools and skills exposed by
  remote MCP and A2A servers, with per-actor credentials.
- **Parallel tool calls.** Read-only calls in one model response run at the
  same time (capped at 4 by default); writes run one at a time, in order.
- **Compaction.** When a session outgrows the model's context window, a summary
  is computed on the work queue, outside the agent's run, so the conversation
  is not interrupted. The log is never rewritten; only what the model is told
  changes.
- **Streaming.** The REST API serves agents, sessions and messages, and
  streams a run over server-sent events as it is recorded.
- **Cancellation.** Stopping a run writes a cancel event to the log and stops
  the work in progress. The log shows who stopped a run and when.
- **Pluggable storage.** Every store sits behind an interface in the shared
  contracts: the event log, the work queue, leases, cancellation, media and
  secrets. Postgres (`pginfra`) and Redis (`redisinfra`) are the reference
  implementations for a service; an in-memory store and a single JSON-lines
  file cover CLIs and tests. Bring your own by implementing the interface.

The blocks
----------

An agent is assembled from small interfaces, each with ready-made
implementations in this repository and free to be replaced with your own:

| Block | Interface | Ready-made implementations |
| --- | --- | --- |
| Event log | `EventPersistor`, `EventSource` | `pginfra.Store` (Postgres), `FileStore` (one JSON-lines file per session), `inmeminfra.MemStore` |
| Work queue | `WorkQueue` | `redisinfra.RedisWorkQueue` (Redis streams), `inmeminfra.MemWorkQueue`, `inmeminfra.DirectWorkQueue` |
| Leases | `ArcLease` | `inmeminfra.MemArcLease`, `redisinfra.RedisLease`, `inmeminfra.NoopLease` |
| Cancellation | `CancelSource`, cancel watcher | `inmeminfra.MemCancels`, `redisinfra.RedisCancels` |
| Tools | `ToolSet`, `ToolRegistry` | local functions, plus `WithMCP` / `WithA2A` to bridge remote servers into the tool surface |
| Skills | `SkillSet`, `SkillSource` | `SKILL.md` folders under a root (devchat's file source); named in the agent definition, offered to the model as the `load_skill` tool over an `<available_skills>` catalog in the prompt, bodies loaded on demand |
| Tasks | `TaskController`, `TaskSet` | started per session by the worker; devchat drives them in-process |
| Models, secrets, media | `ModelResolver`, `SecretStore`, `MediaStore` | per-actor credential resolution; `FileMediaStore` |
| Observation | `EventSink`, `TokenSink`, `Hooks` | `WithHooks`, `WithWebhooks` (HTTP) |

The loop itself is assembled the same way, from options:

    agent.NewAgentLoop(cfg, tools, llm,
        agent.WithMCP(...), agent.WithInterrupts(...), ...)

Runs are executed by the workers you plug in: `ArcWorker` and
`CompactionWorker` consume the queue, and the `ready` module's agents run
them in one process — `SynchronousAgent` in the caller's goroutine,
`PooledAgent` over a pool serving an in-memory queue. A message goes in; the worker folds the log into what the model
should see, runs the model and its tools, and appends the results. A run that
outgrows its budget records a compaction request, which the compaction worker
picks up off the queue, outside the run.

Ready-made assemblies
---------------------

The `ready` module ships two pre-built single-definition, in-process agents
behind identical constructors, for embedding rather than deploying:

    NewSynchronousAgent(ctx, store, spec, models, media, opts...) // runs in the caller's goroutine
    NewPooledAgent(ctx, store, spec, models, media, workers, opts...) // pool over an in-memory queue

Both take a `Spec` — the things themselves: model ref, prompt, tools, skills,
tasks, interrupts, compaction — and a `ModelResolver`, so every run gets its
model client built per session. Layering: `proto` → `agent` → `catalog` →
`api` / `devchat` / `ready`, with `inmeminfra` as a sibling backend of
`pginfra`/`redisinfra` holding the in-memory implementations.

Two complete programs ship in the repository, both built from the blocks
above — examples of what can be assembled, not the only front ends:

    client ── REST + SSE ──▶ api ──▶ work queue ──▶ agent worker
                                                  │ reads and appends
                                                  ▼
                                             event log

- `api` — a REST + SSE service for agents, sessions and messages, streaming
  a run as it is recorded.
- `devchat` — a full-screen terminal UI for trying an agent by hand.

The nine modules in the workspace: `proto` (the events and the interfaces
above), `agent` (the loop, workers, tools), `catalog` (definitions, stores,
API DTOs, resolvers), `ready` (the pre-built agents), `api`, `pginfra`,
`redisinfra` and `inmeminfra` (the backends), `devchat`.

Deploy it your way
------------------

The modules are libraries; the binaries are thin wrappers. That leaves the
deployment shape to you:

- **Distributed.** Run `api` for HTTP and enqueueing, and any number of
  worker processes consuming the queue. The log and the queue sit behind
  their interfaces; reference backends ship in `pginfra` and `redisinfra`.
  Workers scale independently.
- **Single process.** Embed the agent loop in your own binary, as `devchat`
  does, on a file-backed or in-memory log. No infrastructure to run. This is
  the shape for a CLI, a script, or a batch job such as a Kubernetes Job.

The event format is the same in both shapes, so a log written by one is
readable by the other.

Try it in a terminal
--------------------

`devchat` is a full-screen terminal UI for trying an agent by hand:

    export OPENAI_API_KEY=...
    cd devchat
    go run ./cmd/devchat

Type a message and the agent runs until it is your turn again, streaming its
reply and showing each tool call as it happens. Sessions are stored as plain
JSON-lines files: readable with `cat`, and a failure can be replayed.
`/quit` leaves, `/clear` starts a fresh session, `/model <name>` switches
models mid-conversation.

Read more
---------

The `docs/` directory contains the design documents: how the event log is
turned into what a model is told (`PROJECTION.md`), the event vocabulary
(`EVENT-VOCAB.md`), the HTTP API (`API.md`), external providers
(`EXTERNAL-PROVIDERS.md`), webhooks (`WEBHOOKS.md`), and specifications for
the features above — compaction, async tasks, interrupts, cancellation,
re-entry — each with a status section saying what the code already follows.
`AGENT-ASSEMBLIES.md` specifies the module layering (`proto` → `agent` →
`catalog` → frontends) and the pre-built `ready` agents.

Status
------

Kharness is under active development. Sessions, runs, background tasks,
parallel tool calls, human approval, cancellation, compaction, the API and
the terminal harness are implemented. The documents in `docs/` specify the
current behavior and propose changes to parts of it; each document's status
section says which parts the code already follows.
