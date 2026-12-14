// Package cli implements kharness-cli: the agent without a TUI. Config comes
// from flags or files (defaults < config < flags; flags alone suffice), the
// model from the catalog with env-var credentials, and one-shot prompts run
// straight through the agent loop.
package cli

import (
	"fmt"
	"os"
	"path/filepath"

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

// CLIFile is the CLI config file: MCP servers and extra model sources.
type CLIFile struct {
	MCPServers   []MCPServer `yaml:"mcp_servers"`
	ModelSources []byte      `yaml:"-"` // raw ModelCatalog document
	// ModelSourcesRaw carries the raw model_sources document for
	// catalog.ParseModelCatalog.
	ModelSourcesRaw yaml.Node `yaml:"model_sources"`
}

// MCPServer mirrors the agent's MCPServerConfig file shape.
type MCPServer struct {
	Name    string            `yaml:"name"`
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	URL     string            `yaml:"url"`
	AuthKey string            `yaml:"auth_key"`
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

var _ = filepath.Join // keep filepath for later splits
