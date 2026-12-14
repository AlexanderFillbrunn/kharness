// Package cli implements kharness-cli: the agent without a TUI. Config comes
// from flags or files (defaults < config < flags; flags alone suffice), the
// model from the catalog with env-var credentials, and one-shot prompts run
// straight through the agent loop.
package cli

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Default config file locations, relative to the working directory.
const (
	DefaultAgentConfigPath = ".kharness-cli/agent.yaml"
	DefaultCLIConfigPath   = ".kharness-cli/config.yaml"
)

// AgentFile is the agent config file: one agent per document.
type AgentFile struct {
	Name         string                   `yaml:"name"`
	SystemPrompt string                   `yaml:"system_prompt"`
	Model        string                   `yaml:"model"` // "<api>/<model>"
	Tools        map[string][]ToolBinding `yaml:"tools"`
	Interrupts   []InterruptSpec          `yaml:"interrupts"`
	Compaction   map[string]any           `yaml:"compaction"`
}

// ToolBinding names one tool of a source.
type ToolBinding struct {
	Name     string `yaml:"name"`
	Deferred bool   `yaml:"deferred,omitempty"`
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
	// A2ACallback selects how A2A task updates come back: "in_process"
	// (default) serves a loopback notify endpoint, "api" advertises the API
	// service's notify URL (nothing listens locally), "stream" uses the
	// launch's message/stream with no callback URL at all.
	A2ACallback A2ACallback `yaml:"a2a_callback,omitempty"`
	// ModelSourcesRaw carries the raw model_sources document for
	// catalog.ParseModelCatalog.
	ModelSourcesRaw yaml.Node `yaml:"model_sources"`
}

// A2ACallback is the a2a_callback config section.
type A2ACallback struct {
	Mode string `yaml:"mode,omitempty"` // in_process (default) | api | stream
	// APIURL is the API service's notify endpoint, advertised to A2A servers
	// in mode "api" (e.g. https://api.example.com/a2a/notify).
	APIURL string `yaml:"api_url,omitempty"`
}

// MCPServer mirrors the agent's MCPServerConfig file shape: one MCP server
// whose tools the agent offers, optionally prefixed. Exactly one of URL
// (streamable HTTP, remote) or Command (stdio, local) selects the transport;
// AuthKey and Headers apply to the HTTP transport only.
type MCPServer struct {
	Name    string            `yaml:"name"`
	URL     string            `yaml:"url,omitempty"`
	Command string            `yaml:"command,omitempty"`
	Args    []string          `yaml:"args,omitempty"`
	Env     map[string]string `yaml:"env,omitempty"`
	Prefix  string            `yaml:"prefix,omitempty"`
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
