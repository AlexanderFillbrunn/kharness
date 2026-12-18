AGENTS.md
=========

Guidance for coding agents working in this repository.

Workspace and tests
-------------------

This is a Go workspace (`go.work`, Go 1.27) with one module per directory:
`proto`, `agent`, `catalog`, `ready`, `api`, `pginfra`, `redisinfra`,
`inmeminfra`, `devchat`. Run build and tests per module from the workspace
root's `go test ./...` does not work across the workspace — use:

    cd agent && go build ./... && go test ./...

Vendor API mock tests (LLMock)
-----------------------------

`agent/pkg/agent` has two end-to-end layers against mock vendor APIs:

- `TestEndToEndAgainstMockVendor` (agent_e2e_test.go) — in-process
  `httptest` servers with scripted two-turn replies. Runs everywhere,
  no external tools needed. This is the default.
- `TestEndToEndAgainstLLMock` (agent_llmock_test.go) — runs the real agent
  loop against a locally spawned [LLMock](https://github.com/piyook/llm-mock)
  server, an independent implementation of the vendor APIs with its own
  request validation and SSE framing. Skips unless `LLMOCK_BIN` is set.

To set up LLMock in a sandbox:

1. Requires Node.js and npm on `PATH` (Node 22 works; the package targets
   Node 24+).
2. Install the package in a scratch directory **outside the repo** so
   `node_modules` is never committed:

       mkdir -p /tmp/llmock && cd /tmp/llmock && npm init -y && npm install llmock@3.16.1

   Version 3.16.1 or newer is required — earlier releases do not serve the
   OpenAI Responses API.
3. Run the test from the `agent` module:

       cd agent && LLMOCK_BIN=/tmp/llmock/node_modules/llmock/bin/llmock.js \
           go test ./pkg/agent/ -run TestEndToEndAgainstLLMock -v

   `LLMOCK_NODE` overrides the node binary if it is not on `PATH`.

Coverage notes: one chatgpt-preset server covers both OpenAI wire paths
(`/chatgpt/chat/completions` and `/chatgpt/responses`); the claude preset
serves `/v1/messages`; the gemini preset covers only the non-streaming
`Response` call because LLMock emits OpenAI-shaped SSE chunks for gemini —
the gemini streaming path stays covered by the in-process mock.

A2A external mock server
-----------------------------

`TestA2AExternalMockServer` (agent/pkg/agent/a2a_external_test.go) runs the
real [a2a-go](https://github.com/a2aproject/a2a-go) helloworld sample server
as an external process and drives it through `A2ASource`: card fetch, auto
callback mode (stream), streamed task events, and poll to terminal. Skips
unless `A2A_MOCK_BIN` names the built binary. To set it up in a sandbox:

1. Copy the sample out of the module cache (it is read-only) into a scratch
   directory outside the repo:

       mkdir -p /tmp/a2amock && cp -r \
           "$(go env GOMODCACHE)/github.com/a2aproject/a2a-go@v0.3.15/examples/helloworld" /tmp/a2amock/
       chmod -R u+w /tmp/a2amock
       printf 'module a2amock\n\ngo 1.24\n\nrequire github.com/a2aproject/a2a-go v0.3.15\n' > /tmp/a2amock/go.mod

   The sample's executor answers with a bare message, which exercises no task
   lifecycle; extend `helloworld/server/jsonrpc/main.go` to emit a `Task` and
   a final `TaskStatusUpdateEvent` (working → completed) so stream and poll
   have a task to follow.
2. Build and run the test from the `agent` module:

       cd /tmp/a2amock && GOFLAGS=-mod=mod go mod tidy && go build -o a2a-mock ./helloworld/server/jsonrpc
       cd agent && A2A_MOCK_BIN=/tmp/a2amock/a2a-mock go test ./pkg/agent/ -run TestA2AExternalMockServer -v

   The server binds loopback only; nothing is exposed beyond the sandbox.
