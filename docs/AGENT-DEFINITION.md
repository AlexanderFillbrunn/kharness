Agent definition and config
===================

Status
--------------------
Implemented on branch vibe/agent-definition-73f135. AgentDefinition lives in
proto/pkg/common/definition.go and is stored per-field in kharness_agents;
AgentConfig (with nested CompactionConfig and resolved Model) is produced by
the enrich step in agent/pkg/agent/resolver.go; ModelResolver/MapModelResolvers
and common.SecretStore resolve models and credentials per actor; MCP/A2A
configs carry AuthKey resolved through the same store.

The problem
--------------------
Today an agent is described by two overlapping types: `AgentSettings`
(`agent/pkg/agent/resolver.go:137`) is the declarative, JSON-shaped settings
(the file resolver reads it, the catalog resolver unmarshals it from an opaque
blob), and `AgentConfig` (`agent/pkg/agent/config.go:16`) is the build-time
config the agent runs on. Fields exist in both (`SystemPrompt`, the compaction
knobs), defaults are resolved ad hoc in `buildAgent` (`resolver.go:345-403`),
the context window comes from a hardcoded map in the agent package plus a
`Defaults` override block in the settings, and model sources are a plain
`map[string]ModelFactory` held by the process.

The rule
--------------------
One definition type, one enriched config type, and a resolver in between:

*REQ-1* `AgentDefinition` is the single schema of what you set for an agent.
It lives in the proto module, is stored per-field as columns in
`kharness_agents`, and is the same type a settings file holds. It contains
only names and declarative choices — never credentials, never resolved
values, never provider facts.

*REQ-2* `AgentConfig` is the enriched, run-ready config handed to `NewAgentLoop`.
Every field is concrete: no refs, no "unset" markers. It is produced outside
the agent, by the resolver, and the agent never resolves anything itself.

*REQ-3* The model is named as a string `"<source>/<name>"`: `source` selects the
model source via a `ModelResolver` interface, `name` is the model
identifier passed to that source's factory.

*REQ-4* Credentials are resolved per actor at resolve time, inside the lease,
via one `SecretStore` interface (env vars or vault) shared by model sources
and MCP/A2A configs. Secrets are referenced by key, never carried as values,
and never appear in the definition, the config, the DB, or the log.

*REQ-5* Provider-shaped projection lives with the inference resolver: a model
ref resolves to a `ModelProvider{LLM, Projector}`, which `NewAgentLoop` takes as
its third argument — the projector is required, not an option — and the agent
calls the projector instead of `history.Project` directly. Projection modes
(`history.Modes`: foreign-arc / pending / tool-event treatments) are
session-level — stored on `kharness_api_sessions.modes`, fixed at session
creation — not agent-level; the agent passes the session's modes through.

Types
--------------------

Proto module (`proto/pkg/catalog`) — the shared contract:

```go
type AgentDefinition struct {
	Name         string               `json:"name"`
	Description  string               `json:"description,omitempty"`
	SystemPrompt string               `json:"system_prompt,omitempty"`
	Model        string               `json:"model"` // "<source>/<name>"
	Tools        []ToolBinding            `json:"tools"`
	Skills       []SkillBinding           `json:"skills,omitempty"`
	Tasks        []TaskBinding            `json:"tasks,omitempty"`
	Interrupts   []InterruptSpec      `json:"interrupts,omitempty"`
	Compaction   CompactionDefinition `json:"compaction,omitempty"`
	Data         map[string]any       `json:"data,omitempty"` // hook overflow
	CreatedAt    time.Time            `json:"created_at,omitempty"`
	UpdatedAt    time.Time            `json:"updated_at,omitempty"`
}

type ToolBinding  struct{ Source, Name string }
type SkillBinding struct{ Source, Name string }
type TaskBinding  struct{ Source, Name string }

type CompactionDefinition struct {
	Method             string    `json:"method,omitempty"` // "llm" | "prune" | "provider"; "" = off
	Model              string    `json:"model,omitempty"`  // "<source>/<name>" for the "llm" method; "" = agent's model
	LowerBudget        int       `json:"lower_budget,omitempty"`
	HigherBudget       int       `json:"higher_budget,omitempty"`
	KeepRecentTokens   int       `json:"keep_recent_tokens,omitempty"`
	MaxToolResultChars int       `json:"max_tool_result_chars,omitempty"`
	ArcThresholdTokens int       `json:"arc_threshold_tokens,omitempty"`
}
```

`catalog.AgentDef` is deleted; the store record is the definition. `TaskRole`
moves off the definition: the default role is a property of the model/provider
(held with the source), not of the agent.

Agent package (`agent/pkg/agent`) — resolution and runtime:

```go
type AgentConfig struct {
	SystemPrompt         string
	Model                Model            // resolved catalog facts
	Compaction           CompactionConfig // fully resolved; Enabled=false = off
	MaxParallelToolCalls int
}

type CompactionConfig struct {
	Enabled            bool
	LowerBudget        int // default: Model.ContextWindow * 3/4
	HigherBudget       int // default: Model.ContextWindow - ContextWindowReserve
	KeepRecentTokens   int
	MaxToolResultChars int
	ArcThresholdTokens int
}

type Model struct { // resolved model facts, from the model catalog
	Ref             string // "<source>/<name>"
	API             API
	ContextWindow   int
	Reasoning       bool
	DefaultTaskRole string
}

type API string // wire protocol; one LLM implementation per value

const (
	APIAnthropic       API = "anthropic-messages"
	APIOpenAIChat      API = "openai-chat"
	APIOpenAIResponses API = "openai-responses"
	APIGemini          API = "gemini"
)

// SecretStore is the one credential contract for model sources and MCP/A2A
// configs, living in proto/pkg/common. Env impl: <ACTOR>_<KEY> then <KEY>;
// vault impl: lookup by actor+key.
type SecretStore interface {
	Get(ctx context.Context, actor, key string) (string, error)
}

// ModelFactory builds the provider for one model of a source: resolves the
// credentials per actor via the store, constructs the client (base URL & co.
// captured in the closure), and attaches the API's projector.
type ModelFactory func(ctx context.Context, secrets SecretStore, name string) (ModelProvider, error)

// ModelResolver resolves a model ref "<source>/<name>" to a ready provider.
type ModelResolver interface {
	ResolveModel(ctx context.Context, ref string, secrets SecretStore) (ModelProvider, error)
}

// MapModelResolvers is the default resolver: factories keyed by source; the
// ref is split on the first "/" and the source's factory builds the provider.
// A DB- or vault-backed lookup later is just another ModelResolver.
type MapModelResolvers map[string]ModelFactory

func (m MapModelResolvers) ResolveModel(ctx context.Context, ref string, secrets SecretStore) (ModelProvider, error) {
	source, name, err := SplitRef(ref)
	if err != nil {
		return ModelProvider{}, err
	}
	factory, ok := m[source]
	if !ok {
		return ModelProvider{}, fmt.Errorf("no model source %q", source)
	}
	return factory(ctx, secrets, name)
}

type ModelProvider struct {
	LLM     LLM
	Project Projector
}

type Projector interface {
	Project(h *history.History, arcID common.EventID, modes history.Modes, opts history.ProjectionOptions) (*history.ModelTranscript, error)
}
```

`ModelCatalog` (Lookup by `"<source>/<name>"`) supplies the `Model` metadata;
today a process-held catalog replacing the hardcoded `contextWindowCatalog`
(`compaction.go:107`), later optionally the `kharness_models` table.

Database
--------------------

`pginfra/pkg/pginfra/catalog.sql`:

```sql
CREATE TABLE IF NOT EXISTS kharness_agents (
    name          TEXT PRIMARY KEY,
    description   TEXT NOT NULL DEFAULT '',
    system_prompt TEXT NOT NULL DEFAULT '',
    model         TEXT NOT NULL,               -- "<source>/<name>"
    tools         JSONB NOT NULL DEFAULT '[]',
    skills        JSONB NOT NULL DEFAULT '[]',
    tasks         JSONB NOT NULL DEFAULT '[]',
    interrupts    JSONB NOT NULL DEFAULT '[]',
    compaction    JSONB NOT NULL DEFAULT '{}',
    data          JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

One column per definition field. `model` is a plain string today so a future
`kharness_models` table can be introduced as `TEXT REFERENCES kharness_models(id)`
without touching the other columns.

Flow
--------------------

```
AgentDefinition (kharness_agents row, or settings file)
   │  ResolveAgent(ctx with actor, agentID) — inside the lease
   │  ModelResolver.ResolveModel(ctx, def.Model, secrets)
   │    • split "<source>/<name>", creds = secrets.Get(ctx, ActorFrom(ctx), source+"_api_key")
   │    • ModelProvider{LLM: New<API>(creds, name), Project: that API's projector}
   │  model catalog Lookup(def.Model) → Model facts (API, ContextWindow, ...)
   │  fill CompactionConfig defaults from Model.ContextWindow
   ▼
AgentConfig → NewAgentLoop(config, tools, llm, opts...)
```

MCP/A2A use the same store: `MCPServerConfig`/`A2AConfig` carry an `AuthKey`
(secret key, e.g. `"fs_mcp_token"`) instead of an `AuthToken` value, resolved
per actor via `WithMCP(ctx, secrets, cfg)` / `WithA2A(ctx, secrets, cfg)` at
agent build. Static non-secret headers stay as plain values.

Change list
--------------------
1. `proto/pkg/catalog`: add `AgentDefinition`, `ToolBinding`/`SkillBinding`/`TaskBinding`,
   `InterruptSpec`, `CompactionDefinition`; delete `AgentDef`; retype
   `AgentStore`, `MemAgentStore`, scan/webhooks/hooks to `*AgentDefinition`.
2. `pginfra`: new `kharness_agents` schema above; `AgentStore` reads/writes
   column-per-field (generalize `dataJSON`/`scanData`).
3. `api/pkg/api`: handlers/DTO expose the typed definition instead of an
   opaque `Config` blob.
4. `agent/pkg/agent`: delete `AgentSettings`/`CompactionSettings`/
   `DefaultsSettings`/`ModelRef`; `FileResolver` and `CatalogResolver` take a
   `ModelResolver` and consume `catalog.AgentDefinition` directly
   (`settingsOf` disappears); `buildAgent` becomes the enrich step producing
   `AgentConfig` with nested `CompactionConfig` and `Model`.
5. `agent/pkg/agent`: `AgentConfig` loses the flat compaction fields for
   `Compaction CompactionConfig`; `compactionEnabled()` and
   `projectionOptions()` read from it; delete `contextWindowCatalog`,
   `ContextWindow(ref)`, `contextWindowFor`, `DefaultsSettings`.
6. LLM implementations: one file per `API` value (`openai.go` splits into
   chat/responses); each provides its `Projector` (default: delegate to
   `history.Project`); `ModelFactory` returns `ModelProvider`.
7. `proto/pkg/common`: add the shared `SecretStore` interface; `MCPServerConfig`
   and `A2AConfig` switch from `AuthToken` to `AuthKey`, resolved at build.
8. `devchat/internal/harness`: wire `MapModelResolvers` with an env-based
   `SecretStore` (`<ACTOR>_<KEY>`, fallback `<KEY>`).

Open points
--------------------
- Whether compaction budget overrides stay in the definition (current plan:
  yes, optional, defaulted from `Model.ContextWindow`) or move fully to the
  process.
- Decided: the worker's `CompactionPlan` consumes the enriched
  `CompactionConfig` (which now carries `KeepRecentTokens` too), built by the
  same enrich step the agent uses. Enrichment never instantiates an agent;
  the only client it builds is the compactor's, via `ModelResolver` when
  `method: "llm"`. A process that only compacts therefore builds a config and
  a compactor, never a `NewAgentLoop`.
