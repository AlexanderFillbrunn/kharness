package common

import (
	"fmt"
	"strings"
	"time"
)

// AgentDefinition is one agent as the catalog stores it and as a settings
// file holds it: identity and timestamps ride along, the rest is what you
// set. It contains only names and declarative choices — never credentials,
// never resolved values, never provider facts. The enriched, run-ready form
// is the agent package's AgentConfig, produced by the resolver from this.
type AgentDefinition struct {
	Name         string               `json:"name" yaml:"name"`
	Description  string               `json:"description,omitempty" yaml:"description,omitempty"`
	SystemPrompt string               `json:"system_prompt,omitempty" yaml:"system_prompt,omitempty"`
	Model        string               `json:"model" yaml:"model"` // "<source>/<name>", e.g. "openai/gpt-5"
	Tools        []ToolBinding        `json:"tools" yaml:"tools"`
	Skills       []SkillBinding       `json:"skills,omitempty" yaml:"skills,omitempty"`
	Tasks        []TaskBinding        `json:"tasks,omitempty" yaml:"tasks,omitempty"`
	Interrupts   []InterruptSpec      `json:"interrupts,omitempty" yaml:"interrupts,omitempty"`
	Compaction   CompactionDefinition `json:"compaction,omitempty" yaml:"compaction,omitempty"`

	// Data carries the columns of a custom agents table the harness does not
	// know; hooks read and write it, the harness ignores it.
	Data      map[string]any `json:"data,omitempty" yaml:"data,omitempty"`
	CreatedAt time.Time      `json:"created_at,omitempty" yaml:"created_at,omitempty"`
	UpdatedAt time.Time      `json:"updated_at,omitempty" yaml:"updated_at,omitempty"`
}

// ToolBinding names one tool a definition wants — the source that runs it
// and the tool's name there — plus agent-level settings for it (approval,
// timeouts, ...) added as fields later. A source is a provider the process
// already holds, so a definition can pick its tools but never invent them.
type ToolBinding struct {
	Source string `json:"source" yaml:"source"`
	Name   string `json:"name" yaml:"name"`
}

// SkillBinding names one skill a definition wants, like a tool binding.
type SkillBinding struct {
	Source string `json:"source" yaml:"source"`
	Name   string `json:"name" yaml:"name"`
}

// TaskBinding names one kind of task a definition wants, like a tool
// binding: the source holds both the kind's metadata and the controller
// that starts it.
type TaskBinding struct {
	Source string `json:"source" yaml:"source"`
	Name   string `json:"name" yaml:"name"`
}

// InterruptSpec is one configured interrupt: a tool the model may call to
// hold the arc until a human answers. The request schema is the tool's input
// schema verbatim; the call's arguments land in the interrupt's Context, and
// the description is what the human is asked, in words.
//
// There is deliberately no response schema: the answer is information the
// model reads as a note, never something the agent validates.
type InterruptSpec struct {
	Name        string `json:"name" yaml:"name"`
	Description string `json:"description" yaml:"description"`

	// RequestSchema is the tool's input schema, a JSON schema as the MCP
	// tools carry them.
	RequestSchema any `json:"request_schema,omitempty" yaml:"request_schema,omitempty"`
}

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

// SplitRef splits a "<source>/<name>" reference on the first "/". A ref
// without "/" is an error, never a guess.
func SplitRef(ref string) (source, name string, err error) {
	source, name, ok := strings.Cut(ref, "/")
	if !ok || source == "" || name == "" {
		return "", "", fmt.Errorf("catalog: %q is not a \"<source>/<name>\" reference", ref)
	}
	return source, name, nil
}
