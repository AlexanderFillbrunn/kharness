// Package cli implements kharness-cli: the agent without a TUI. Config comes
// from flags or files (defaults < config < flags; flags alone suffice), the
// model from the catalog with env-var credentials, and one-shot prompts run
// straight through the agent loop.
package cli

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Default config file locations, relative to the working directory.
const (
	DefaultAgentConfigPath = ".kharness-cli/agent.yaml"
	DefaultCLIConfigPath   = ".kharness-cli/config.yaml"
)

// AgentFile is the agent config file: one agent per document.
type AgentFile struct {
	Name         string `yaml:"name"`
	SystemPrompt string `yaml:"system_prompt"`
	Model        string `yaml:"model"` // "<api>/<model>"
	// Tools binds tools as "<source>/<name>" refs; "<source>/*" takes the
	// whole source. DeferredTools are the same refs, held back until the
	// model activates them. Tasks binds task kinds the same way. A nil list
	// selects every configured source.
	Tools         []string        `yaml:"tools"`
	DeferredTools []string        `yaml:"deferred_tools,omitempty"`
	Tasks         []string        `yaml:"tasks"`
	Interrupts    []InterruptSpec `yaml:"interrupts"`
	Compaction    map[string]any  `yaml:"compaction"`
}

// InterruptSpec mirrors the agent core's interrupt shape.
type InterruptSpec struct {
	Name          string         `yaml:"name"`
	Description   string         `yaml:"description"`
	RequestSchema map[string]any `yaml:"request_schema"`
}

// CLIFile is the CLI config file: MCP servers, remote A2A agents and extra
// model sources.
type CLIFile struct {
	MCPServers []MCPServer `yaml:"mcp_servers"`
	A2AAgents  []A2AAgent  `yaml:"a2a_agents"`
	// ModelSourcesRaw carries the raw model_sources document for
	// catalog.ParseModelCatalog.
	ModelSourcesRaw yaml.Node `yaml:"model_sources"`
}

// A2ACallbackConfig mirrors agent.A2ACallback's file shape.
type A2ACallbackConfig struct {
	Mode       string        `yaml:"mode,omitempty"`
	APIURL     string        `yaml:"api_url,omitempty"`
	Interval   time.Duration `yaml:"interval,omitempty"`
	NotifyPath string        `yaml:"notify_path,omitempty"`
}

// MCPServer mirrors the agent's MCPServerConfig file shape: one MCP server
// whose tools the agent offers as "<name>/<tool>". Exactly one of URL
// (streamable HTTP, remote) or Command (stdio, local) selects the transport;
// AuthKey and Headers apply to the HTTP transport only.
type MCPServer struct {
	Name    string            `yaml:"name"`
	URL     string            `yaml:"url,omitempty"`
	Command string            `yaml:"command,omitempty"`
	Args    []string          `yaml:"args,omitempty"`
	Env     map[string]string `yaml:"env,omitempty"`
	AuthKey string            `yaml:"auth_key,omitempty"`
	Headers map[string]string `yaml:"headers,omitempty"`
}

// A2AAgent mirrors the agent's A2AConfig file shape: one remote A2A agent
// whose skills the agent offers as task kinds.
type A2AAgent struct {
	Name    string            `yaml:"name"`
	BaseURL string            `yaml:"base_url"`
	AuthKey string            `yaml:"auth_key,omitempty"`
	Headers map[string]string `yaml:"headers,omitempty"`
	// Callback selects how this agent reports task progress; empty means
	// auto (from the agent card's capabilities).
	Callback A2ACallbackConfig `yaml:"callback,omitempty"`
}

// loadYAML reads path into v when the file exists; a missing default file is
// not an error.
func loadYAML(path string, v any, required bool) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) && !required {
			return nil
		}
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := yaml.Unmarshal(data, v); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	return nil
}

// loadAgentFile reads the agent config from path, or the default when empty.
func loadAgentFile(path string) (*AgentFile, error) {
	if path == "" {
		path = DefaultAgentConfigPath
	}
	f := &AgentFile{}
	if err := loadYAML(path, f, false); err != nil {
		return nil, err
	}
	return f, nil
}

// loadCLIFile reads the CLI config from path, or the default when empty.
func loadCLIFile(path string) (*CLIFile, error) {
	if path == "" {
		path = DefaultCLIConfigPath
	}
	f := &CLIFile{}
	if err := loadYAML(path, f, false); err != nil {
		return nil, err
	}
	return f, nil
}

// configPaths returns the agent config path in effect (flag or default).
func agentConfigPath(flag string) string {
	if flag != "" {
		return flag
	}
	return DefaultAgentConfigPath
}
