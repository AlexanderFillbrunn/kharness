package cli

import (
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// validateSourceNames refuses duplicate or empty source names across
// mcp_servers and a2a_agents: the name is the prefix of every tool and task
// the source contributes, so it must be unique for the flat namespace to
// stay unambiguous.
func validateSourceNames(cliFile *CLIFile) error {
	seen := map[string]string{}
	claim := func(kind, name string) error {
		if name == "" {
			return fmt.Errorf("%s entry needs a name", kind)
		}
		if other, dup := seen[name]; dup {
			return fmt.Errorf("source name %q is used by both %s and %s", name, other, kind)
		}
		seen[name] = kind
		return nil
	}
	for _, s := range cliFile.MCPServers {
		if err := claim("mcp_servers", s.Name); err != nil {
			return err
		}
	}
	for _, a := range cliFile.A2AAgents {
		if err := claim("a2a_agents", a.Name); err != nil {
			return err
		}
	}
	return nil
}

// selectedMCPServers returns the MCP servers the agent definition selects:
// with no tools bindings every configured server is selected; otherwise only
// the names the bindings map keys, and an unknown key is an error.
func selectedMCPServers(cfg *effective) ([]MCPServer, error) {
	bindings := cfg.agentFile.Tools
	if bindings == nil {
		return cfg.cliFile.MCPServers, nil
	}
	known := map[string]bool{}
	for _, s := range cfg.cliFile.MCPServers {
		known[s.Name] = true
	}
	var out []MCPServer
	for _, s := range cfg.cliFile.MCPServers {
		if _, ok := bindings[s.Name]; ok {
			out = append(out, s)
		}
	}
	for name := range bindings {
		if !known[name] {
			return nil, fmt.Errorf("tools binding names unknown source %q", name)
		}
	}
	return out, nil
}

// selectedA2AAgents is selectedMCPServers for the tasks bindings.
func selectedA2AAgents(cfg *effective) ([]A2AAgent, error) {
	bindings := cfg.agentFile.Tasks
	if bindings == nil {
		return cfg.cliFile.A2AAgents, nil
	}
	known := map[string]bool{}
	for _, a := range cfg.cliFile.A2AAgents {
		known[a.Name] = true
	}
	var out []A2AAgent
	for _, a := range cfg.cliFile.A2AAgents {
		if _, ok := bindings[a.Name]; ok {
			out = append(out, a)
		}
	}
	for name := range bindings {
		if !known[name] {
			return nil, fmt.Errorf("tasks binding names unknown source %q", name)
		}
	}
	return out, nil
}

// selectTools filters one MCP source's tools down to the names its binding
// lists; a "*" entry keeps the whole source. An unknown tool name is an error.
func selectTools(src agent.ToolSourceResult, bindings []ToolBinding) (agent.ToolSourceResult, error) {
	if bindings == nil {
		return src, nil
	}
	keep := map[string]bool{}
	for _, b := range bindings {
		if b.Name == "*" {
			return src, nil
		}
		keep[b.Name] = true
	}
	all := src.Tools.All()
	var out []*agent.Tool
	for _, t := range all {
		bare := t.Name[len(src.Prefix)+len(common.SourceSeparator):]
		if keep[bare] {
			out = append(out, t)
			delete(keep, bare)
		}
	}
	if len(keep) > 0 {
		for name := range keep {
			return src, fmt.Errorf("tools binding names unknown tool %q of source %q", name, src.Prefix)
		}
	}
	if len(out) == 0 {
		return agent.ToolSourceResult{}, nil
	}
	return agent.ToolSourceResult{Prefix: src.Prefix, Tools: agent.NewToolSet(out)}, nil
}

// selectTasks is selectTools for task kinds, keyed by bare skill name.
func selectTasks(src agent.TaskSourceResult, names []string) (agent.TaskSourceResult, error) {
	if names == nil {
		return src, nil
	}
	keep := map[string]bool{}
	for _, n := range names {
		if n == "*" {
			return src, nil
		}
		keep[n] = true
	}
	var out []common.Task
	for _, m := range src.Tasks.All() {
		bare := m.Name[len(src.Prefix)+len(common.SourceSeparator):]
		if keep[bare] {
			out = append(out, m)
			delete(keep, bare)
		}
	}
	if len(keep) > 0 {
		for name := range keep {
			return src, fmt.Errorf("tasks binding names unknown skill %q of source %q", name, src.Prefix)
		}
	}
	if len(out) == 0 {
		return agent.TaskSourceResult{}, nil
	}
	return agent.TaskSourceResult{Prefix: src.Prefix, Tasks: common.NewTaskSet(out), Controller: src.Controller}, nil
}
