package agent

import (
	"strings"
)

// toolingPromptEnabled reports whether the synthesized tooling sections are
// appended to the config's system prompt. A nil ToolingPrompt is the default:
// append.
func toolingPromptEnabled(c *AgentConfig) bool {
	return c.ToolingPrompt == nil || *c.ToolingPrompt
}

// assembleSystemPrompt builds the agent's effective system prompt: the
// configured prompt followed by one section per internal tooling surface the
// agent actually has, in a fixed order. The sections carry only the contract
// the tool list cannot say — tool names and per-tool descriptions already
// travel in the tools array, so they are not repeated here, except the skills
// catalog, which is the discovery surface for load_skill.
func assembleSystemPrompt(base string, a *AgentLoop) string {
	var sections []string
	if a.skills != nil && len(a.skills.All()) > 0 {
		sections = append(sections, skillsSection(a.skills))
	}
	if a.tasks != nil && len(a.tasks.All()) > 0 {
		sections = append(sections, tasksSection())
	}
	if len(a.interruptSpecs) > 0 {
		sections = append(sections, interruptsSection())
	}
	if len(a.deferredTools()) > 0 {
		sections = append(sections, deferredToolsSection())
	}
	if len(sections) == 0 {
		return base
	}
	var b strings.Builder
	b.WriteString(base)
	for _, s := range sections {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(s)
	}
	return b.String()
}

// tasksSection explains how async tasks reach the model. The tool names are
// not repeated: the tools array carries them.
func tasksSection() string {
	return "<async_tasks>\n" +
		"Tasks run beside the conversation. Their reports, results and questions arrive as tool " +
		"results on the poll channel — never as user messages. A question a task asks must be " +
		"answered through the task-input tool; never invent task output. Cancel a task through " +
		"the cancel tool when the user asks for it.\n" +
		"</async_tasks>"
}

// interruptsSection explains the approval flow.
func interruptsSection() string {
	return "<interrupts>\n" +
		"Some tool calls are held for human approval before they run. What is being asked of the " +
		"human is in the call's interrupt description.\n" +
		"</interrupts>"
}

// deferredToolsSection explains the session-level semantics of deferred tools:
// activation lasts past the current turn, withdrawal removes the tool from
// the request.
func deferredToolsSection() string {
	return "<deferred_tools>\n" +
		"Some tools are deferred: not offered until the search tool activates them for a query. " +
		"An activation lasts for the rest of the session, across turns; the remove tool withdraws " +
		"a tool and it leaves the request entirely.\n" +
		"</deferred_tools>"
}
