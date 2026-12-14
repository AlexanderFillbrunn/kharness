package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

// Exit statuses.
const (
	ExitOK    = 0
	ExitUsage = 1
	ExitRun   = 2
)

// options are the parsed command line, flags layered over config files.
type options struct {
	configPath     string
	cliConfigPath  string
	model          string
	systemPrompt   string
	promptFile     string
	agent          string
	user           string
	logPath        string
	contextWindow  int64
	mode           string
	input          string
	output         string
	session        string
	positionalArgs []string
}

// Run executes the CLI with args (without the binary name), writing output to
// stdout and diagnostics to stderr. It returns the process exit status.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	opts, err := parseFlags(args, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	cfg, err := loadConfig(opts)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	return run(ctx, cfg, opts, stdout, stderr)
}

func parseFlags(args []string, stderr io.Writer) (*options, error) {
	fs := flag.NewFlagSet("kharness-cli", flag.ContinueOnError)
	fs.SetOutput(stderr)
	o := &options{}
	fs.StringVar(&o.configPath, "config", "", "agent config file (default .kharness-cli/agent.yaml)")
	fs.StringVar(&o.configPath, "c", "", "agent config file (shorthand)")
	fs.StringVar(&o.cliConfigPath, "cli-config", "", "CLI config file (default .kharness-cli/config.yaml)")
	fs.StringVar(&o.model, "model", "", "model ref <api>/<model>")
	fs.StringVar(&o.model, "m", "", "model ref (shorthand)")
	fs.StringVar(&o.systemPrompt, "system-prompt", "", "system prompt")
	fs.StringVar(&o.systemPrompt, "p", "", "system prompt (shorthand)")
	fs.StringVar(&o.promptFile, "system-prompt-file", "", "file to read the system prompt from")
	fs.StringVar(&o.agent, "agent", "", "agent name from the config file")
	fs.StringVar(&o.agent, "a", "", "agent name (shorthand)")
	fs.StringVar(&o.user, "user", "", "user name recorded on the arc")
	fs.StringVar(&o.user, "u", "", "user name (shorthand)")
	fs.StringVar(&o.logPath, "log", "", "log file")
	fs.Int64Var(&o.contextWindow, "context-window", 0, "context window override (tokens)")
	fs.StringVar(&o.mode, "mode", "final", "output mode: text|final|full")
	fs.StringVar(&o.input, "i", "", "input file or '-' for stdin")
	fs.StringVar(&o.output, "o", "", "output file or '-' for stdout")
	fs.StringVar(&o.session, "s", "", "session log file (JSONL), resumed if present")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	o.positionalArgs = fs.Args()
	switch o.mode {
	case "text", "final", "full":
	default:
		return nil, fmt.Errorf("unknown --mode %q: want text|final|full", o.mode)
	}
	if o.session != "" && o.output != "" {
		return nil, fmt.Errorf("-s and -o are mutually exclusive")
	}
	return o, nil
}

// effective is the merged configuration: defaults < config files < flags.
type effective struct {
	agentFile *AgentFile
	cliFile   *CLIFile
	opts      *options
	prompt    string // positional prompt or empty
}

// loadConfig merges the config files and flags into the effective config.
func loadConfig(o *options) (*effective, error) {
	agentFile, err := loadAgentFile(agentConfigPath(o.configPath))
	if err != nil {
		return nil, err
	}
	cliFile, err := loadCLIFile(o.cliConfigPath)
	if err != nil {
		return nil, err
	}
	// Flags win over the file.
	if o.model != "" {
		agentFile.Model = o.model
	}
	prompt := ""
	if o.systemPrompt != "" {
		prompt = o.systemPrompt
	} else if o.promptFile != "" {
		data, err := os.ReadFile(o.promptFile)
		if err != nil {
			return nil, fmt.Errorf("read system prompt file: %w", err)
		}
		prompt = string(data)
	} else {
		prompt = agentFile.SystemPrompt
	}
	if prompt != "" {
		agentFile.SystemPrompt = prompt
	}
	if len(o.positionalArgs) > 0 {
		if len(o.positionalArgs) > 1 {
			return nil, fmt.Errorf("at most one positional prompt")
		}
	}
	return &effective{agentFile: agentFile, cliFile: cliFile, opts: o, prompt: firstArg(o.positionalArgs)}, nil
}

func firstArg(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return strings.TrimSpace(args[0])
}
