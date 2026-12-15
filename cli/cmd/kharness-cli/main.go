// kharness-cli runs the agent without a TUI: config via flags or files,
// one-shot prompts or session files.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"fillbrunn.ai/kube-agent/cli/pkg/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(cli.Run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
