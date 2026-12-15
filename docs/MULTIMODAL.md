# Multimodal

Purpose
--------------------
A user message and a tool result can carry media — an image, an audio sample —
and the model can be shown it. Bytes never enter the event log: the log
carries references, and a pluggable media store holds the bytes.

    event log  ──fold──▶  History  ──project──▶  ModelTranscript  ──encode──▶  provider messages
                                                              │
                                                   media refs resolved through
                                                   the run's session-scoped store

Model
--------------------

    events.ContentPart     one piece of a message: Text, or Media *MediaRef
    events.MediaRef        {store, key, mime, size, sha256} — a reference, never bytes
    events.ToolResult      a tool's structured outcome: text plus media parts

`UserMessagePayload.Content` is a `[]ContentPart`. A tool result that carries
media is recorded as an `events.ToolResult`; anything else keeps the shapes it
had. There is no backwards compatibility with the old string-only content:
no old log is loaded.

Storage
--------------------
`common.MediaStore` is one namespace's view of media — `Put`/`Get` and no
way to escape the namespace, so a holder cannot re-scope. `common.MediaStoreProvider`
mints stores: `Store(namespace) (MediaStore, error)`. The provider is held by
the wiring layer only (the worker, the API service); consumers receive a
plain store. What a namespace means — key prefix, bucket, tenant column — is
the backend's to decide.

    inmeminfra.MemMediaStoreProvider     in-memory, per-namespace stores (tests, single process)
    common.FileMediaStoreProvider    one subdirectory per namespace under a root
    common.PrefixMediaStoreProvider  decorates a provider with a prefix, for a
                                     backend shared by several concerns

The framework imposes no key structure: the worker calls
`provider.Store(sessionID)` with the bare session ID. Where the same backend
serves other purposes as well, the wiring decorates the provider with a
prefix outside the framework.

Flow
--------------------
1. Ingress (API `postMessage`, devchat, `Local.Ask`) writes attachment bytes
   to the session's store — minted from the provider with the session ID —
   before the opening event is persisted, and records `MediaRef`s in the
   event.
2. The worker mints `sessionMedia := provider.Store(ref.SessionID)` per work
   item and hands it to the run as `RunOptions.SessionMedia` (required; a
   run without one is refused). The agent passes it to the model call as
   `LLMOptions.Media`.
3. The fold and projection carry the parts through unchanged; the projection
   stays a pure function of the log — refs, not bytes.
4. The encoder resolves each `MediaRef` through `LLMOptions.Media` and emits a
   content array (`text` / `image_url` data-URL parts) when a message carries
   media; a plain string otherwise. The summarizer path encodes media as text
   placeholders.
5. A tool that returns `mcp.ImageContent`/`mcp.AudioContent` has the bytes
   stored into `SessionMedia` by the agent before the `TOOL_RESULT` event is
   written, which records an `events.ToolResult` with refs.
6. Token estimation charges `history.MediaTokenEstimate` per media part, so
   context-budget checks cannot ignore media.

Isolation
--------------------
A session's store is confined to that session's namespace: a key from another
session is an error, not a miss, and a `MediaStore` has no method to mint
another scope. The only object with scoping power is the provider, which lives
in the wiring layer and is never handed down.

Reading media back
--------------------
The HTTP surface serves the bytes a session's log references:

    GET /api/v1/sessions/{sid}/media/{key}

The handler mints the store with the bare session ID — the same namespace the
worker uses — so a key from another session is a 404, not a leak. The route is
covered by auth like every session route, under its own op
`catalog.OpSessionMedia` ("session.media"), so a policy can allow session reads
while denying media reads; a denial is a 403 and writes nothing. `MessageDTO`
carries the refs in `attachments` (its `content` renders placeholders), never
the bytes.

Ingest is capped at the surface, before anything is stored:
`apiproto.ValidateMediaIngest` allows `image/*` and `audio/*` only — what the
encoder can actually show the model — and refuses items over the serving app's
cap, `Server.MaxAttachmentBytes` (default `apiproto.DefaultMaxMediaBytes`,
10 MiB; the limit belongs to the app, since a network-backed store may differ
from a local one). A refused attachment is a 400 and writes no event. In devchat, `/attach <file>` stores a local file into the session's
store (mime from the extension, sniffed from the bytes otherwise) and sends
the ref with the next message.
