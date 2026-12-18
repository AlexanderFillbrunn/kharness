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

// refsOf returns the source names the flat "<source>/<name>" ref lists name.
func refsOf(refs []string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, ref := range refs {
		src, _, err := common.SplitRef(ref)
		if err != nil {
			return nil, err
		}
		out[src] = true
	}
	return out, nil
}

// selectedMCPServers returns the MCP servers the agent definition selects:
// with no tools bindings every configured server is selected; otherwise only
// the sources the refs name, and an unknown source is an error.
func selectedMCPServers(cfg *effective) ([]MCPServer, error) {
	if cfg.agentFile.Tools == nil && cfg.agentFile.DeferredTools == nil {
		return cfg.cliFile.MCPServers, nil
	}
	named, err := refsOf(append(append([]string(nil), cfg.agentFile.Tools...), cfg.agentFile.DeferredTools...))
	if err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, s := range cfg.cliFile.MCPServers {
		known[s.Name] = true
	}
	var out []MCPServer
	for _, s := range cfg.cliFile.MCPServers {
		if named[s.Name] {
			out = append(out, s)
		}
	}
	for name := range named {
		if !known[name] {
			return nil, fmt.Errorf("tools binding names unknown source %q", name)
		}
	}
	return out, nil
}

// selectedA2AAgents is selectedMCPServers for the tasks bindings.
func selectedA2AAgents(cfg *effective) ([]A2AAgent, error) {
	if cfg.agentFile.Tasks == nil {
		return cfg.cliFile.A2AAgents, nil
	}
	named, err := refsOf(cfg.agentFile.Tasks)
	if err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, a := range cfg.cliFile.A2AAgents {
		known[a.Name] = true
	}
	var out []A2AAgent
	for _, a := range cfg.cliFile.A2AAgents {
		if named[a.Name] {
			out = append(out, a)
		}
	}
	for name := range named {
		if !known[name] {
			return nil, fmt.Errorf("tasks binding names unknown source %q", name)
		}
	}
	return out, nil
}

// selectTools filters one source's tools down to the names its refs list;
// a "<source>/*" ref keeps the whole source. Refs of other sources are
// ignored here. An unknown tool name is an error.
func selectTools(src agent.ToolSourceResult, refs, deferredRefs []string) (agent.ToolSourceResult, error) {
	keep, deferred, err := refNames(refs, src.Prefix)
	if err != nil {
		return agent.ToolSourceResult{}, err
	}
	d, _, err := refNames(deferredRefs, src.Prefix)
	if err != nil {
		return agent.ToolSourceResult{}, err
	}
	for name := range d {
		deferred[name] = true
	}
	if keep == nil {
		keep = map[string]bool{"*": true}
	}
	all := src.Tools.All()
	var out []*agent.Tool
	for _, t := range all {
		bare := t.Name[len(src.Prefix)+1:]
		if keep["*"] || keep[bare] {
			cp := *t
			if deferred[bare] {
				cp.Deferred = true
			}
			out = append(out, &cp)
			delete(keep, bare)
			delete(deferred, bare)
		}
	}
	if len(keep) > 0 && !keep["*"] {
		for name := range keep {
			return agent.ToolSourceResult{}, fmt.Errorf("tools binding names unknown tool %q of source %q", name, src.Prefix)
		}
	}
	if len(deferred) > 0 {
		for name := range deferred {
			return agent.ToolSourceResult{}, fmt.Errorf("deferred_tools binding names unknown tool %q of source %q", name, src.Prefix)
		}
	}
	if len(out) == 0 {
		return agent.ToolSourceResult{}, nil
	}
	return agent.ToolSourceResult{Prefix: src.Prefix, Tools: agent.NewToolSet(out)}, nil
}

// refNames splits the refs of one source into bare names; a nil refs list
// means nil (the caller treats that as "all").
func refNames(refs []string, prefix string) (map[string]bool, map[string]bool, error) {
	if refs == nil {
		return nil, nil, nil
	}
	keep := map[string]bool{}
	for _, ref := range refs {
		src, name, err := common.SplitRef(ref)
		if err != nil {
			return nil, nil, err
		}
		if src != prefix {
			continue
		}
		keep[name] = true
	}
	return keep, map[string]bool{}, nil
}

// selectTasks is selectTools for task kinds, without the deferred mark.
func selectTasks(src agent.TaskSourceResult, refs []string) (agent.TaskSourceResult, error) {
	keep, _, err := refNames(refs, src.Prefix)
	if err != nil {
		return agent.TaskSourceResult{}, err
	}
	if keep == nil {
		keep = map[string]bool{"*": true}
	}
	var out []common.Task
	for _, m := range src.Tasks.All() {
		bare := m.Name[len(src.Prefix)+1:]
		if keep["*"] || keep[bare] {
			out = append(out, m)
			delete(keep, bare)
		}
	}
	if len(keep) > 0 && !keep["*"] {
		for name := range keep {
			return agent.TaskSourceResult{}, fmt.Errorf("tasks binding names unknown kind %q of source %q", name, src.Prefix)
		}
	}
	if len(out) == 0 {
		return agent.TaskSourceResult{}, nil
	}
	return agent.TaskSourceResult{Prefix: src.Prefix, Tasks: common.NewTaskSet(out), Controller: src.Controller}, nil
}
