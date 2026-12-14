package catalog

import (
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// AgentDefinition is one agent as the catalog stores it and as a settings
// file holds it: identity and timestamps ride along, the rest is what you
// set. It contains only names and declarative choices — never credentials,
// never resolved values, never provider facts. The enriched, run-ready form
// is the agent package's AgentConfig, produced by the resolver from this.
type AgentDefinition struct {
	Name         string                `json:"name" yaml:"name"`
	Description  string                `json:"description,omitempty" yaml:"description,omitempty"`
	SystemPrompt string                `json:"system_prompt,omitempty" yaml:"system_prompt,omitempty"`
	Model        string                `json:"model" yaml:"model"` // "<source>/<name>", e.g. "openai/gpt-5"
	Tools        []ToolBinding         `json:"tools" yaml:"tools"`
	Skills       []SkillBinding        `json:"skills,omitempty" yaml:"skills,omitempty"`
	Tasks        []TaskBinding         `json:"tasks,omitempty" yaml:"tasks,omitempty"`
	Interrupts   []agent.InterruptSpec `json:"interrupts,omitempty" yaml:"interrupts,omitempty"`
	Compaction   CompactionDefinition  `json:"compaction,omitempty" yaml:"compaction,omitempty"`

	// Data carries the columns of a custom agents table the harness does not
	// know; hooks read and write it, the harness ignores it.
	Data      map[string]any `json:"data,omitempty" yaml:"data,omitempty"`
	CreatedAt time.Time      `json:"created_at,omitempty" yaml:"created_at,omitempty"`
	UpdatedAt time.Time      `json:"updated_at,omitempty" yaml:"updated_at,omitempty"`
}

// ToolBinding names one tool a definition wants: the source holds the tool,
// the name is what the model calls. A deferred binding is not declared to the
// model up front; it is offered through the search_tools tool and declared
// only once an DEFERRED_TOOLS_DELTA record activates it.
type ToolBinding struct {
	Source   string `json:"source" yaml:"source"`
	Name     string `json:"name" yaml:"name"`
	Deferred bool   `json:"deferred,omitempty" yaml:"deferred,omitempty"`
}

// SkillBinding names one skill a definition wants, like a tool binding: the
// set it comes from, held by the process, and the skill's name in it. An
// empty name takes every skill the set holds.
type SkillBinding struct {
	Source string `json:"source" yaml:"source"`
	Name   string `json:"name,omitempty" yaml:"name,omitempty"`
}

// TaskBinding names one kind of task a definition wants, like a tool
// binding: the source holds both the kind's metadata and the controller
// that starts it.
type TaskBinding struct {
	Source string `json:"source" yaml:"source"`
	Name   string `json:"name" yaml:"name"`
}

// Interrupts are configured with the agent core's own InterruptSpec — a
// definition names them, the running agent is configured with them, and one
// type serves both.

// CompactionDefinition is what a definition says about compaction. Empty
// Method disables compaction.
type CompactionDefinition struct {
	// Method names the compactor: "llm", "prune" or "provider".
	Method string `json:"method,omitempty" yaml:"method,omitempty"`

	// Model is the model the "llm" method summarises with, as
	// "<source>/<name>". Empty means the agent's own model.
	Model string `json:"model,omitempty" yaml:"model,omitempty"`

	// LowerBudget triggers a compaction request, in input tokens. Defaults
	// to three quarters of the context window.
	LowerBudget int `json:"lower_budget,omitempty" yaml:"lower_budget,omitempty"`

	// HigherBudget suspends runs, in estimated tokens. Defaults to the
	// context window less the reserve.
	HigherBudget int `json:"higher_budget,omitempty" yaml:"higher_budget,omitempty"`

	// KeepRecentTokens is the tail the cut always leaves above it.
	KeepRecentTokens int `json:"keep_recent_tokens,omitempty" yaml:"keep_recent_tokens,omitempty"`

	// MaxToolResultChars caps one tool result's contribution to a transcript.
	MaxToolResultChars int `json:"max_tool_result_chars,omitempty" yaml:"max_tool_result_chars,omitempty"`

	// ArcThresholdTokens is the arc size that moves the cut to the arc's
	// live boundary.
	ArcThresholdTokens int `json:"arc_threshold_tokens,omitempty" yaml:"arc_threshold_tokens,omitempty"`
}
