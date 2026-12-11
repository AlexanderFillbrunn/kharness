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
