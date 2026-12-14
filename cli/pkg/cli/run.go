package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// run executes one turn: build the model from the catalog and env credentials,
// run the agent loop over a one-arc history holding the prompt, render the
// reply per --mode.
func run(ctx context.Context, cfg *effective, o *options, stdout, stderr io.Writer) int {
	prompt := cfg.prompt
	if prompt == "" && o.input == "" && o.session == "" {
		// No positional prompt, no -i, no -s: read stdin.
		o.input = "-"
	}
	if prompt == "" && o.input != "" {
		data, err := readInput(o.input)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		prompt = strings.TrimSpace(string(data))
	}
	if prompt == "" {
		fmt.Fprintln(stderr, "kharness-cli: no prompt given")
		return ExitUsage
	}

	modelRef := cfg.agentFile.Model
	if modelRef == "" {
		fmt.Fprintln(stderr, "kharness-cli: no model: set -m/--model or model in the agent config")
		return ExitUsage
	}
	if !strings.Contains(modelRef, "/") {
		fmt.Fprintf(stderr, "kharness-cli: model ref %q is not <api>/<model>\n", modelRef)
		return ExitUsage
	}

	mc, err := buildModelCatalog(cfg.cliFile)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	if err := checkModelRef(mc, modelRef); err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	model := catalog.LookupModel(mc, modelRef)
	if o.contextWindow > 0 {
		model.ContextWindow = int(o.contextWindow)
	}

	credential, err := common.NewModelRefEnvStore(common.EnvSecretStore{}).Credential(ctx, modelRef)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: no credential for %s: %v\n", modelRef, err)
		return ExitUsage
	}
	media := inmeminfra.NewMemMediaStore()
	llm, err := catalog.NewCatalogModelResolver(mc).ResolveModel(ctx, modelRef, credential, media, model.Capabilities)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: resolve model %s: %v\n", modelRef, err)
		return ExitUsage
	}

	agentLoop, err := agent.NewAgentLoop(&agent.AgentConfig{SystemPrompt: cfg.agentFile.SystemPrompt, Model: model})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: build agent: %v\n", err)
		return ExitRun
	}

	arcID := common.NewEventID()
	actor := users.Actor{UserID: o.user}
	h, err := history.Replay([]*events.Event{{
		SessionID: "cli", ID: arcID, Seq: 0, Timestamp: time.Now(),
		Typ: events.UserMessageEventType, CorrelationID: &arcID, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent(prompt), Actor: actor},
	}})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitRun
	}

	store := inmeminfra.NewMemStore()
	runErr := agentLoop.Run(ctx, agent.RunOptions{
		Persistor:    store,
		History:      h,
		ArcID:        arcID,
		LLM:          llm,
		SessionMedia: media,
	})
	if runErr != nil {
		fmt.Fprintf(stderr, "kharness-cli: run failed: %v\n", runErr)
		return ExitRun
	}

	_, evs, err := store.GetEventsForArc(ctx, common.ArcRef{SessionID: "cli", ArcID: arcID}, common.ReadOptions{})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: read the run's log: %v\n", err)
		return ExitRun
	}
	reply := lastAssistantText(evs)
	if o.mode == "text" || o.mode == "final" {
		fmt.Fprintln(stdout, reply)
	}
	// "full" rendering lands with split (b); for now it prints the reply too.
	if o.mode == "full" {
		fmt.Fprintln(stdout, reply)
	}
	return ExitOK
}

// lastAssistantText returns the last assistant message text in the events.
func lastAssistantText(evs []*events.Event) string {
	for i := len(evs) - 1; i >= 0; i-- {
		ev := evs[i]
		if ev.Typ == events.AssistantMessageEventType {
			if pl, ok := ev.Payload.(events.AssistantMessagePayload); ok {
				return pl.Content
			}
		}
	}
	return ""
}

// buildModelCatalog merges the vendor defaults with the CLI config's
// model_sources document.
func buildModelCatalog(cliFile *CLIFile) (*catalog.ModelCatalog, error) {
	base, err := catalog.NewDefaultModelCatalog(catalog.DefaultAPIs(), nil)
	if err != nil {
		return nil, err
	}
	if cliFile == nil || cliFile.ModelSourcesRaw.Kind == 0 {
		return base, nil
	}
	data, err := yamlMarshalNode(&cliFile.ModelSourcesRaw)
	if err != nil {
		return nil, fmt.Errorf("encode model_sources: %w", err)
	}
	extra, err := catalog.ParseModelCatalog(data)
	if err != nil {
		return nil, fmt.Errorf("parse model_sources: %w", err)
	}
	models := map[string]agent.Model{}
	for k, v := range base.Models {
		models[k] = v
	}
	for k, v := range extra.Models {
		models[k] = v
	}
	merged, err := catalog.NewModelCatalog(catalog.MergeAPIs(base.APIs, extra.APIs), models)
	if err != nil {
		return nil, err
	}
	if extra.DefaultContextWindow > 0 {
		merged.DefaultContextWindow = extra.DefaultContextWindow
	}
	return merged, nil
}

// checkModelRef refuses a ref whose api the catalog does not know — an
// unknown API name is a hard error, never a fallback.
func checkModelRef(mc *catalog.ModelCatalog, ref string) error {
	api, _, _ := strings.Cut(ref, "/")
	if _, ok := mc.APIs[api]; !ok {
		return fmt.Errorf("unknown api %q in model ref %q", api, ref)
	}
	return nil
}

// readInput reads the input file, or stdin for "-".
func readInput(path string) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(os.Stdin)
	}
	return os.ReadFile(path)
}
