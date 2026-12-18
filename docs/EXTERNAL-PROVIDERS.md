External providers: MCP tools and A2A tasks
=============================================

Status: implemented. `WithMCP` bridges one MCP server into an agent's tool
surface; `WithA2A` bridges one remote A2A agent's skills into its task
surface. Both are `AgentOption`s on `NewAgentLoop`, both connect at build so an
unreachable server or a name collision fails the build rather than a run,
and both take auth and transport options. See `agent/pkg/agent/mcp.go` and
`agent/pkg/agent/a2a.go`.

    agent.NewAgentLoop(cfg, tools, llm,
        agent.WithMCP(agent.MCPServerConfig{
            Name: "fs", Endpoint: "https://mcp.internal/fs/mcp",
            AuthKey:  "fs_mcp_token",                       // resolved per actor via the SecretStore
            Headers: map[string]string{"X-Tenant": "acme"}, // extra headers
            // HTTPClient: client,                          // or your own
            // Prefix: "fs_",                               // namespace remote names
            // Transport: stdioTransport,                   // non-HTTP / tests
            // ConnectTimeout: 10 * time.Second, Logger: l,
        }),
        agent.WithA2A(agent.A2AConfig{
            Name: "researcher", BaseURL: "https://a2a.internal/researcher",
            AuthKey:  "a2a_token",
        }),
    )

MCP → tools
--------------------
`WithMCP` lists the server's tools once at connect and folds a provider over
the session into the agent's tools. Calls go out under the server's own name;
`Prefix` renames what the model sees. Remote `ReadOnlyHint` annotations
survive, so remote read-only tools join parallel waves like local ones. A
remote name colliding with a local tool, a task kind or an interrupt fails
`NewAgentLoop` (the duplicate check spans all combined providers). The session
lives as long as the agent; the standalone SSE stream is disabled because the
tool list is fixed at build.

A2A → tasks
--------------------
`WithA2A` resolves the agent card (`{BaseURL}/.well-known/agent-card.json`,
then `/.well-known/agent.json`) with the official
[a2a-go](https://github.com/a2aproject/a2a-go) SDK and maps each skill to a
task kind: the skill's ID (or name) as the kind name, its description. The
kinds are offered to the model exactly like local task kinds — one tool per
kind plus the cancel/answer tools.

The controller speaks A2A through the SDK's client (JSON-RPC transport,
`message/send`, `tasks/cancel`). Each skill's tool takes an envelope
`{contextId?, args}`: the controller sends the inner `args` as a message part
(a data part when it is a JSON object) with **no `taskId`** (the server assigns one; a server that does not know
an ID refuses it) and `contextId` only when the model passed one. The context id
names the conversation at the remote agent: tasks sharing it share that
agent's conversation state, so a follow-up task sees what earlier tasks in the
conversation did. Omit it to start a new conversation (the agent assigns a
fresh id, returned in the launch response); pass the context id a previous
task returned to continue that conversation with a new task — each task gets
its own task id regardless. The server's launch response (its task
object, carrying the context id whether or not we sent one) is recorded on
the `ASYNC_TASK_LAUNCH_RESULT` event and rendered as the start call's result,
so the context id reaches the model. If the server answers with a task of its
own ID, that ID becomes the launch's `ExternalRef`, recorded in the
`ASYNC_TASK_LAUNCH_RESULT` event (falling back to our task ID when the server
assigned none) — that field is what routes the server's callbacks to the
task: index it in the log store
(e.g. a jsonb path index over `ASYNC_TASK_LAUNCH_RESULT` in Postgres, or a
secondary key maintained at persist time in Redis), and the callback
component resolves `external_ref` → `TaskRef{SessionID, ID}` before calling
`ingress.TaskReports.Report`, which persists the event and enqueues the work
item. Cancel and input address the remote task by the vendor ID from the
launch, remembered in the process-bound controller.

If the run has no controller of its own, the agent's combined task set acts
as one when it is a `TaskSource` (which `WithA2A`'s combination is), so a
process that only builds an agent can still start A2A tasks; the worker path
(`WithTaskController`) is unchanged.

Logging
--------------------
Both bridges follow docs/LOGGING.md: `component=mcp` / `component=a2a` tags,
IDs, names, methods and outcomes only — never tool arguments, task args, input
text, or the runner's raw response (that lives in the launch-result event).
