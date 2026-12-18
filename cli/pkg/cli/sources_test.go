package cli

import (
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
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
	cfg.agentFile.Tools = []string{"jira/*"}
	cfg.agentFile.Tasks = []string{"remote/research"}
	mcp, err = selectedMCPServers(cfg)
	if err != nil || len(mcp) != 1 || mcp[0].Name != "jira" {
		t.Errorf("with bindings: mcp = %v, err = %v, want only jira", mcp, err)
	}
	a2a, err := selectedA2AAgents(cfg)
	if err != nil || len(a2a) != 1 || a2a[0].Name != "remote" {
		t.Errorf("with bindings: a2a = %v, err = %v, want only remote", a2a, err)
	}
	cfg.agentFile.Tools = []string{"nosuch/*"}
	if _, err := selectedMCPServers(cfg); err == nil {
		t.Error("a binding naming an unknown source was accepted")
	}
}

func TestSelectToolsFiltersByBinding(t *testing.T) {
	src := agent.ToolSourceResult{
		Prefix: "jira",
		Tools: agent.NewToolSet([]*agent.Tool{
			{Name: "jira/create_issue"},
			{Name: "jira/list_issues"},
		}),
	}
	out, err := selectTools(src, []string{"jira/create_issue"}, nil)
	if err != nil {
		t.Fatalf("selectTools: %v", err)
	}
	if tools := out.Tools.All(); len(tools) != 1 || tools[0].Name != "jira/create_issue" {
		t.Errorf("tools = %v, want only jira/create_issue", toolNamesOf(tools))
	}
	if _, err := selectTools(src, []string{"jira/nosuch"}, nil); err == nil {
		t.Error("an unknown tool binding was accepted")
	}
	if out, err := selectTools(src, []string{"jira/*"}, nil); err != nil || len(out.Tools.All()) != 2 {
		t.Errorf("'*' = %v, %v, want the whole source", out.Tools.All(), err)
	}
}

func TestSelectToolsDeferredRefs(t *testing.T) {
	src := agent.ToolSourceResult{
		Prefix: "jira",
		Tools: agent.NewToolSet([]*agent.Tool{
			{Name: "jira/create_issue"},
			{Name: "jira/search"},
		}),
	}
	out, err := selectTools(src, []string{"jira/*"}, []string{"jira/search"})
	if err != nil {
		t.Fatalf("selectTools: %v", err)
	}
	tools := out.Tools.All()
	if len(tools) != 2 {
		t.Fatalf("tools = %v, want both", toolNamesOf(tools))
	}
	for _, tool := range tools {
		if tool.Name == "jira/search" && !tool.Deferred {
			t.Error("jira/search was not marked deferred")
		}
		if tool.Name == "jira/create_issue" && tool.Deferred {
			t.Error("jira/create_issue was marked deferred")
		}
	}
	if _, err := selectTools(src, []string{"jira/*"}, []string{"jira/nosuch"}); err == nil {
		t.Error("an unknown deferred tool was accepted")
	}
	// A tool in both lists is deferred: the deferred mark wins.
	out, err = selectTools(src, []string{"jira/search"}, []string{"jira/search"})
	if err != nil {
		t.Fatalf("selectTools: %v", err)
	}
	if tools := out.Tools.All(); len(tools) != 1 || !tools[0].Deferred {
		t.Errorf("tool in both lists = %v, want one deferred tool", toolNamesOf(tools))
	}
}

func toolNamesOf(tools []*agent.Tool) []string {
	var out []string
	for _, t := range tools {
		out = append(out, t.Name)
	}
	return out
}
