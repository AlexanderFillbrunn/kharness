package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

func TestFlagParsingAndModes(t *testing.T) {
	o, err := parseFlags([]string{"-m", "openai/gpt-5", "--mode", "full", "hello"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if o.model != "openai/gpt-5" || o.mode != "full" || o.positionalArgs[0] != "hello" {
		t.Errorf("parsed = %+v", o)
	}
	if _, err := parseFlags([]string{"--mode", "bogus"}, &bytes.Buffer{}); err == nil {
		t.Error("bogus mode accepted")
	}
	if _, err := parseFlags([]string{"-s", "a.jsonl", "-o", "b.jsonl"}, &bytes.Buffer{}); err == nil {
		t.Error("-s with -o accepted")
	}
}

func TestConfigPrecedenceFlagsOverFile(t *testing.T) {
	dir := t.TempDir()
	agentPath := filepath.Join(dir, "agent.yaml")
	if err := os.WriteFile(agentPath, []byte("name: test\nsystem_prompt: from file\nmodel: openai/gpt-4o\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	o := &options{configPath: agentPath, model: "anthropic/claude-sonnet", positionalArgs: []string{"hi"}}
	cfg, err := loadConfig(o)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.agentFile.Model != "anthropic/claude-sonnet" {
		t.Errorf("model = %s, want the flag to win", cfg.agentFile.Model)
	}
	if cfg.agentFile.SystemPrompt != "from file" {
		t.Errorf("prompt = %q, want the file's", cfg.agentFile.SystemPrompt)
	}
	if cfg.prompt != "hi" {
		t.Errorf("prompt = %q", cfg.prompt)
	}
}

func TestMissingConfigFilesAreFine(t *testing.T) {
	dir := t.TempDir()
	o := &options{configPath: filepath.Join(dir, "absent.yaml"), cliConfigPath: filepath.Join(dir, "absent2.yaml")}
	cfg, err := loadConfig(o)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.agentFile == nil || cfg.cliFile == nil {
		t.Error("empty configs should still produce structs")
	}
}

func TestBuildModelCatalogMergesModelSources(t *testing.T) {
	cliFile := &CLIFile{}
	if err := yaml.Unmarshal([]byte(`
model_sources:
  apis:
    custom:
      api: openai
      base_url: https://example.test/v1
      models:
        mini:
          context_window: 64000
`), cliFile); err != nil {
		t.Fatal(err)
	}
	mc, err := buildModelCatalog(cliFile)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := mc.Lookup("openai/gpt-5"); !ok {
		t.Error("vendor default model missing after merge")
	}
	m, ok := mc.Lookup("custom/mini")
	if !ok {
		t.Fatal("custom model missing after merge")
	}
	if m.ContextWindow != 64000 {
		t.Errorf("custom/mini context window = %d, want 64000", m.ContextWindow)
	}
}

func TestUnknownAPIInModelRefIsRefused(t *testing.T) {
	mc, err := buildModelCatalog(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkModelRef(mc, "nosuchapi/mini"); err == nil {
		t.Error("unknown api accepted")
	}
	if err := checkModelRef(mc, "openai/gpt-5"); err != nil {
		t.Errorf("known ref refused: %v", err)
	}
}

var _ = agent.Model{}
