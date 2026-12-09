Agent assemblies: module layering and pre-built agents
===================

Status
--------------------
Proposed; nothing here is implemented yet. The PooledAgent exists on this
branch as `agent/pkg/agent/pool.go` in its first form (AgentDefinition +
Sources + plain LLM constructor); this document is the design it is to be
reworked into.

The problem
--------------------
"Agent" currently names three different things at once: the stored
`AgentDefinition`, the running `AgentLoop`, and the ready-made single-process
assemblies (`SynchronousAgent`, and the new `PooledAgent`). The definition
resolution machinery (`FileResolver`, `CatalogResolver`, `buildAgent`,
`SelectTools/Skills/Tasks`, `ModelCatalog`) sits inside the agent core even
though only framework consumers use it, so core functions take catalog-level
types (`buildAgent` and `compactionPlan` take a `ModelCatalog`). The local
assemblies take a definition plus source maps plus a pre-built `LLM`, which
freezes the model client's media store at construction: only
`RunOptions.SessionMedia` is per-session, never the client. And compaction
has two warts: `compactionPlan` resolves a model even for `prune`, and
`TranscriptLLM` duplicates what `LLM` + `LLMOptions{SystemPrompt, Media}`
already do over a projected transcript.

The rule
--------------------
One layering, dependencies only ever pointing down, with the backends as
siblings of proto:

    proto  ->  agent  ->  catalog  ->  api / cli (devchat) / ready
    ^^^
    +-- inmeminfra   (like pginfra, redisinfra)

*REQ-1* **proto** holds only what the workers running the loop and the
ingress share: `events`, `history`, `users`, `ingress`, `webhooks`, and
`common` minus the definition types — stores, queue, leases, cancels,
secrets, media, tokens, taskdef (`TaskController`/`TaskSet`), refs.

*REQ-2* **agent** is the core: `AgentLoop`, `ArcWorker`, `CompactionWorker`,
the `Compactor` implementations, tool/skill/task types, `LLM`/`ModelResolver`/
`Model` facts, and the resolver *interfaces* (`AgentResolver`,
`CompactionResolver`, `FixedResolver`, `ChainResolvers`). Core never
references a catalog, a definition, or a source map.

*REQ-3* **catalog** is a new top-level module (`fillbrunn.ai/kube-agent/catalog`)
holding everything only framework consumers need: the storage contracts
(`AgentStore`/`SessionStore`/`Session`/mem stores, moved from
`proto/pkg/catalog`), the API DTOs (from `proto/pkg/api`), the definition
types (moved from `proto/pkg/common/definition.go`), `ModelCatalog` +
`LookupModel` (no built-in catalog of well-known models — the facts go stale),
and the resolver layer moved out of
agent core (`FileResolver`, `CatalogResolver`, `buildAgent`, `Select*`,
`enrichConfig`, the definition-based compactor builder). api and devchat
import this instead of reaching into agent for resolvers.

*REQ-4* **ready** holds the pre-built agents (see below). It imports `agent`,
`catalog` and `inmeminfra`, never the reverse.

*REQ-4a* **inmeminfra** is a new top-level module
(`fillbrunn.ai/kube-agent/inmeminfra`, package at `inmeminfra/pkg/inmeminfra`,
mirroring `redisinfra/pkg/redisinfra`) holding every in-memory
implementation currently in `proto/pkg/common`: `MemStore`, `MemWorkQueue`,
`DirectWorkQueue`, `MemArcLease`, `MemSessionLease`, `NoopLease`,
`NoopSessionLease`, `MemCancels`, `MemTokenBroker`, `MemEventHints`,
`MemMediaStore`, `MemMediaStoreProvider`, and their tests. The interfaces
they satisfy stay in proto. The file-backed `FileStore`/`FileMediaStore`
stay in proto for now (they are a CLI backend, not in-memory; a `fileinfra`
can take them later if wanted). Nothing in proto's non-test code uses the
mem implementations, so the move is clean; `ready` uses `inmeminfra` for
its in-memory defaults (queue, leases, cancels).

Compaction in core, minus the definition types
--------------------
A compactor is self-contained: it owns its `TranscriptLimits`, draws its own
watermark over the fold, projects through that cut, and compacts the region.
There is no `CompactionPlan`; the worker never sees a transcript, a watermark,
or the limits — it folds once under the lease, hands the `*history.History`
to the compactor, and writes what comes back:

    type Compactor interface {
        // Compact draws this compactor's own cut over the fold, projects
        // through it, and compacts that region. The result carries the
        // watermark it accounted for, for the COMPACTED record.
        Compact(ctx context.Context, h *history.History, modes history.Modes) (CompactionResult, error)
    }

    type CompactionResult struct {
        ThroughSeq int               // the watermark the compactor accounted for
        Summary    string
        Usage      *events.TokenUsage
        // No Method, no ModelID: the compactor does not report its own
        // identity. The method selected it and the model ref was resolved
        // by the caller — see Compaction below.
    }

    // Compaction is what ResolveCompaction hands back: the compactor plus
    // the stamp for the COMPACTED record.
    type Compaction struct {
        Compactor Compactor
        Method    string  // the mode that selected the compactor
        ModelRef  string  // the ref the compactor's model resolved under; "" for prune
    }

*REQ-5* `TranscriptLLM` is deleted. The LLM-summary call goes through the
ordinary `LLM.Response(ctx, &t, &LLMOptions{SystemPrompt: compactionPrompt,
Media: media})`, with the session media carried on the compactor from
resolution time. Core exports one constructor per mode; each takes its
limits and embeds a shared base whose `Cut` rule is today's
`computeWatermark` + `ProjectThrough` — overridable per compactor, since the
cut is policy and may differ (a lossy summary may keep a larger tail):

    NewPruneCompactor(limits TranscriptLimits) Compactor       // no model, nothing
    NewLLMCompactor(llm LLM, media common.MediaStore, limits TranscriptLimits) Compactor
    NewProviderCompactor(llm LLM, limits TranscriptLimits) Compactor

*REQ-6* `CompactionResolver.ResolveCompaction` returns a `*Compaction` (the
plan type is gone). The definition-based builder lives in **catalog**, not
core, and resolves the model lazily — only the `llm` and `provider` branches
touch it; `prune` resolves nothing (no model, no credential, no catalog):

    func NewCompactor(ctx, c CompactionDefinition, modelRef string,
        src ModelSource, media common.MediaStore) (*agent.Compaction, error)

    type ModelSource struct {
        Models  agent.ModelResolver
        Catalog ModelCatalog      // nil → DefaultModel facts (task role "user")
        Secrets common.SecretStore
    }

`modelRef` is whatever ref the caller chose — `c.Model` if set, else the
agent's ref; the defaulting policy is the caller's, not the builder's. The
limits come from the definition's fields with the exported `Default*`
fallbacks and need no model facts (the context window feeds only the agent
config's budget defaults, never the compactor). Note the limits also stay in
`AgentConfig`, because the run projects with them too (`llm.go`'s
`projectionOptions`); the catalog layer derives them once from the
definition and hands them to both — single source, two consumers.

The worker's flow, end to end: session lease → one fold → mint session media
→ `ResolveCompaction` → `c.Compactor.Compact(ctx, h, w.modes)` → persist
`COMPACTED{ThroughSeq: result.ThroughSeq, Summary: result.Summary,
Method: c.Method, ModelID: c.ModelRef, Usage: result.Usage}` — identity
(method, model ref) stamped from the resolver's selection, output from the
compactor — → fold it → snapshot → completion scan over `h` (arcs with
released, unresolved suspensions are re-enqueued). The completion scan and
the snapshot work off the folded history alone; the transcript never leaves
the compactor.

The ready package: pre-built agents
--------------------
`ready` offers two single-definition, in-process agents behind identical
signatures:

    func NewSynchronousAgent(ctx, store Store, spec Spec, models agent.ModelResolver, media common.MediaStoreProvider, opts ...Option) (*SynchronousAgent, error)
    func NewPooledAgent(ctx, store Store, spec Spec, models agent.ModelResolver, media common.MediaStoreProvider, opts ...Option) (*PooledAgent, error)

*REQ-7* `Spec` holds the things themselves — no source names, no bindings:

    type Spec struct {
        Model        string                     // "<source>/<name>": the resolution key for ModelResolver + secrets
        SystemPrompt string
        Tools        agent.ToolProvider         // nil: none; agent.CombineTools(...) to merge
        Skills       agent.SkillSet             // nil: none
        Tasks        agent.TaskSource           // nil: none — also the worker's controller and ingress source
        Interrupts   []catalog.InterruptSpec
        Compaction   catalog.CompactionDefinition
    }

*REQ-8* One `Option` type (`func(optionTarget)`, unexported setter interface)
shared by both constructors, with plain names — free in a fresh package:
`WithLogger`, `WithModes`, `WithTokenSink`, `WithEventSink`, `WithHooks`,
`WithSnapshotPolicy`, `WithCredentials(token)` (installs a fixed
`SecretStore` answering every key with the token; MCP/A2A keep their own
stores via `WithMCP`/`WithA2A` agent options), and `WithWorkers(n)`
(PooledAgent only; no-op on the synchronous one).

*REQ-9* The model is a `ModelResolver`, not a pre-built `LLM`, so every run
gets its client built per session with the session media store injected
(`ArcWorker.Work` → `ResolveModel(ctx, ref, credential, sessionMedia, role)`).
`ready` passes no catalog: agent-config enrichment uses `DefaultModel(spec.Model)`
facts (32000 window), and `Spec.Compaction` budgets override explicitly.

*REQ-10* `SynchronousAgent` keeps its methods (`Ask`/`AnswerInterrupt` return
the settled history; `History`; `Cancel`) but is rebuilt on the new
signature. `PooledAgent` runs a pool of `WithWorkers(n)` consumers over an
internal `inmeminfra.MemWorkQueue` (leases and cancels stay in-memory and
hidden),
with `Ask` (persist + enqueue, returns the arc ID), `AskAndWait` (waits on
the queue's settled hook), `AnswerInterrupt`, `Cancel`, `History`, `Stop`
(drains), and `Report` — the one way into the task ingress built inside over
the pool's own persistor and queue; the agent ID is stamped by the agent.

Migration order
--------------------
1. new `inmeminfra` module: move the mem implementations and their tests out
   of `proto/pkg/common`; proto keeps the interfaces and the file-backed
   stores. (First because `ready` needs it.)
2. agent core: compactor constructors, delete `TranscriptLLM`, catalog-free
   signatures; remove `local.go`/`pool.go` from agent.
3. new `catalog` module: absorb `proto/pkg/catalog`, `proto/pkg/api`,
   `common/definition.go`, and agent's resolver machinery; add `ModelSource`
   and the def-based `NewCompactor`.
4. new `ready` module/package: `Spec`, options, both agents, moved tests
   (with their own fake LLM), in-memory defaults from `inmeminfra`.
5. api/devchat re-point imports (`catalog.NewFileResolver`,
   `catalog.MemAgentStore`, `inmeminfra.NewMemStore`, …); `go.work` gains the
   new modules; README's assemblies paragraph names `ready`.
