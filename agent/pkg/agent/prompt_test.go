package agent

import (
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// promptTestAgent builds an agent with one of each tooling surface: a skill
// set, a task set, an interrupt and a deferred tool.
func promptTestAgent(t *testing.T, cfg *AgentConfig) *AgentLoop {
	t.Helper()
	registry := NewToolRegistry()
	if err := registry.RegisterTool(&mcp.Tool{Name: "scale", Description: "deferred", Meta: mcp.Meta{DeferredToolMetaKey: "deferred"}}, nil); err != nil {
		t.Fatalf("register deferred: %v", err)
	}
	tasks := &fakeTaskSource{kinds: map[string]common.Task{"auditor": {Name: "auditor", Description: "audit the cluster"}}}
	a, err := NewAgentLoop(cfg, WithTools(regTools(t, registry)),
		WithSkills(skillSlice(testSkillSet())),
		WithTasks(registryTasks(tasks), nil),
		WithInterrupts([]InterruptSpec{{Name: "approve", Description: "a human approves"}}),
	)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	return a
}

// The tooling sections are assembled once at NewAgentLoop, after the base
// prompt, one per surface the agent has, in a fixed order.
func TestAssembleSystemPromptAppendsAllSectionsInOrder(t *testing.T) {
	a := promptTestAgent(t, &AgentConfig{SystemPrompt: "base prompt"})
	prompt := a.systemPrompt
	sections := []string{"<available_skills>", "<async_tasks>", "<interrupts>", "<deferred_tools>"}
	prev := strings.Index(prompt, "base prompt")
	if prev != 0 {
		t.Fatalf("prompt starts with %q, want the base prompt", prompt[:min(len(prompt), 20)])
	}
	for _, s := range sections {
		i := strings.Index(prompt, s)
		if i < 0 {
			t.Fatalf("prompt lacks %s:\n%s", s, prompt)
		}
		if i < prev {
			t.Errorf("%s at %d comes before the previous section at %d", s, i, prev)
		}
		prev = i
	}
	// The contract sections carry no tool names; only the skills catalog does.
	if strings.Contains(prompt, "poll_task_state") || strings.Contains(prompt, "search_tools") {
		t.Errorf("a tooling section repeats a tool name:\n%s", prompt)
	}
}

// ToolingPrompt false sends only the configured prompt, no tooling sections.
func TestToolingPromptOptOut(t *testing.T) {
	off := new(false)
	a := promptTestAgent(t, &AgentConfig{SystemPrompt: "base prompt", ToolingPrompt: off})
	if a.systemPrompt != "base prompt" {
		t.Errorf("prompt with tooling_prompt=false = %q, want the bare configured prompt", a.systemPrompt)
	}
}

// A nil ToolingPrompt is the default: the sections are appended. An agent
// with no tooling surfaces gets its configured prompt back unchanged.
func TestToolingPromptDefaultAndEmpty(t *testing.T) {
	a := promptTestAgent(t, &AgentConfig{SystemPrompt: "base prompt"})
	if !strings.Contains(a.systemPrompt, "<available_skills>") {
		t.Errorf("nil tooling_prompt did not append the sections:\n%s", a.systemPrompt)
	}
	plain, err := NewAgentLoop(&AgentConfig{SystemPrompt: "base prompt"})
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	if plain.systemPrompt != "base prompt" {
		t.Errorf("prompt without tooling surfaces = %q, want the configured one", plain.systemPrompt)
	}
}

// An empty base prompt still gets the sections, without a leading separator.
func TestAssembleSystemPromptWithoutBase(t *testing.T) {
	a := promptTestAgent(t, &AgentConfig{})
	if strings.HasPrefix(a.systemPrompt, "\n") {
		t.Errorf("prompt starts with a separator: %q", a.systemPrompt[:min(10, len(a.systemPrompt))])
	}
	if !strings.Contains(a.systemPrompt, "<available_skills>") {
		t.Errorf("sections missing from a base-less prompt:\n%s", a.systemPrompt)
	}
}
