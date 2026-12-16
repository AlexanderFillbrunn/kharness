package cli

import (
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

func cliFileWith(mcpNames, a2aNames []string) *CLIFile {
	f := &CLIFile{}
	for _, n := range mcpNames {
		f.MCPServers = append(f.MCPServers, MCPServer{Name: n, URL: "http://x"})
	}
	for _, n := range a2aNames {
		f.A2AAgents = append(f.A2AAgents, A2AAgent{Name: n, BaseURL: "http://x"})
	}
	return f
}

func TestValidateSourceNamesRejectsDuplicates(t *testing.T) {
	if err := validateSourceNames(cliFileWith([]string{"jira"}, []string{"jira"})); err == nil {
		t.Error("a name used by both mcp_servers and a2a_agents was accepted")
	}
	if err := validateSourceNames(cliFileWith([]string{"jira", "jira"}, nil)); err == nil {
		t.Error("a duplicate mcp server name was accepted")
	}
	if err := validateSourceNames(cliFileWith([]string{"jira"}, []string{"remote"})); err != nil {
		t.Errorf("distinct names refused: %v", err)
	}
	if err := validateSourceNames(cliFileWith([]string{""}, nil)); err == nil {
		t.Error("an empty name was accepted")
	}
}

func TestSourceSelection(t *testing.T) {
	cfg := &effective{
		agentFile: &AgentFile{},
		cliFile:   cliFileWith([]string{"jira", "fs"}, []string{"remote"}),
	}
	// No bindings: everything configured is selected.
	mcp, err := selectedMCPServers(cfg)
	if err != nil || len(mcp) != 2 {
		t.Errorf("no bindings: mcp = %v, err = %v, want both servers", mcp, err)
	}
	// Bindings present: only named sources, unknown keys refused.
	cfg.agentFile.Tools = map[string][]ToolBinding{"jira": {{Name: "*"}}}
	cfg.agentFile.Tasks = map[string][]string{"remote": {"research"}}
	mcp, err = selectedMCPServers(cfg)
	if err != nil || len(mcp) != 1 || mcp[0].Name != "jira" {
		t.Errorf("with bindings: mcp = %v, err = %v, want only jira", mcp, err)
	}
	a2a, err := selectedA2AAgents(cfg)
	if err != nil || len(a2a) != 1 || a2a[0].Name != "remote" {
		t.Errorf("with bindings: a2a = %v, err = %v, want only remote", a2a, err)
	}
	cfg.agentFile.Tools = map[string][]ToolBinding{"nosuch": {{Name: "*"}}}
	if _, err := selectedMCPServers(cfg); err == nil {
		t.Error("a binding naming an unknown source was accepted")
	}
}

func TestSelectToolsFiltersByBinding(t *testing.T) {
	src := agent.ToolSourceResult{
		Prefix: "jira",
		Tools: agent.NewToolSet([]*agent.Tool{
			{Metadata: toolMeta("jira/create_issue")},
			{Metadata: toolMeta("jira/list_issues")},
		}),
	}
	out, err := selectTools(src, []ToolBinding{{Name: "create_issue"}})
	if err != nil {
		t.Fatalf("selectTools: %v", err)
	}
	if tools := out.Tools.All(); len(tools) != 1 || tools[0].Metadata.Name != "jira/create_issue" {
		t.Errorf("tools = %v, want only jira/create_issue", toolNamesOf(tools))
	}
	if _, err := selectTools(src, []ToolBinding{{Name: "nosuch"}}); err == nil {
		t.Error("an unknown tool binding was accepted")
	}
	if out, err := selectTools(src, []ToolBinding{{Name: "*"}}); err != nil || len(out.Tools.All()) != 2 {
		t.Errorf("'*' = %v, %v, want the whole source", out.Tools.All(), err)
	}
}

func toolMeta(name string) common.ToolMetadata { return common.ToolMetadata{Name: name} }

func toolNamesOf(tools []*agent.Tool) []string {
	var out []string
	for _, t := range tools {
		out = append(out, t.Metadata.Name)
	}
	return out
}
