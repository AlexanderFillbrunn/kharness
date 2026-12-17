package common

import "context"

// MaxToolNameLen is the longest full tool name we offer the model: vendors
// cap tool-name length (commonly 64 characters), so names are validated at
// build time against this limit rather than failing at the provider.
const MaxToolNameLen = 64

// Tool is one tool: its declaration — free of any provider SDK type, the
// agent converts to the wire form when it materializes a request's tool list,
// and a bridge converts from the wire form at connect — and how a call runs.
type Tool struct {
	Name        string         `json:"name" yaml:"name"`
	Description string         `json:"description,omitempty" yaml:"description,omitempty"`
	InputSchema map[string]any `json:"input_schema,omitempty" yaml:"input_schema,omitempty"`

	// Deferred marks the tool as held back from the model at binding time,
	// until a run activates it. It is declarative only: the runtime
	// "activated" state is an overlay the agent applies per request, never
	// stored here.
	Deferred bool `json:"deferred,omitempty" yaml:"deferred,omitempty"`

	Annotations ToolAnnotations `json:"annotations,omitempty" yaml:"annotations,omitempty"`

	// Invoke runs the call; only needed in this process, at the call site.
	Invoke func(ctx context.Context, args any) (ToolOutcome, error) `json:"-" yaml:"-"`
}

// GetName implements Named.
func (t *Tool) GetName() string { return t.Name }

// SafeToRepeat reports whether running the tool twice with the same arguments
// is as good as running it once. It answers from the tool's own annotations,
// so a tool that declares neither hint is not safe to repeat.
func (t Tool) SafeToRepeat() bool {
	return t.Annotations.ReadOnlyHint || t.Annotations.IdempotentHint
}

// ReadOnly reports whether the tool declares that it only reads, so calls to
// it may run beside each other. It answers from the tool's own annotations, so
// a tool that declares no hint is not read-only.
//
// This is deliberately narrower than SafeToRepeat: an idempotent call may
// still mutate, and two of those racing is what parallel waves exist to
// prevent. See docs/PARALLEL-TOOLS.md.
func (t Tool) ReadOnly() bool {
	return t.Annotations.ReadOnlyHint
}

// ToolAnnotations are the hints the wire protocol also carries.
type ToolAnnotations struct {
	Title           string `json:"title,omitempty" yaml:"title,omitempty"`
	ReadOnlyHint    bool   `json:"read_only_hint,omitempty" yaml:"read_only_hint,omitempty"`
	DestructiveHint bool   `json:"destructive_hint,omitempty" yaml:"destructive_hint,omitempty"`
	IdempotentHint  bool   `json:"idempotent_hint,omitempty" yaml:"idempotent_hint,omitempty"`
	OpenWorldHint   bool   `json:"open_world_hint,omitempty" yaml:"open_world_hint,omitempty"`
}

// ToolOutcome is what a tool produced, in the terms the log records it in.
type ToolOutcome struct {
	Result  any
	IsError bool
}

// Skill is one skill: its declaration and how its files load.
type Skill struct {
	Name        string
	Description string

	// Load reads one of the skill's files and returns its content: path empty
	// is the skill's body, otherwise a reference file inside the skill, which
	// the body mentions for progressive disclosure. Implementations confine
	// path to the skill's own directory.
	Load func(ctx context.Context, path string) (string, error)
}

// GetName implements Named.
func (s *Skill) GetName() string { return s.Name }
