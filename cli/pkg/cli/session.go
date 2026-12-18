package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"io"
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

// sessionID is the session every CLI run files its log under; a session file
// carries its own, but one-shot runs share this one.
const sessionID = "cli"

// runSession is the full CLI run: resolve the model, build or resume the
// session, feed it the input, run the agent, render per --mode.
func runSession(ctx context.Context, cfg *effective, stdout, stderr io.Writer) int {
	o := cfg.opts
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

	// The store: a session or output file is a FileStore (resumed/appended in
	// place); otherwise an in-memory store and stdout rendering.
	var store *common.FileStore
	var memStore *inmeminfra.MemStore
	var outFile *common.FileStore
	switch {
	case o.session != "":
		store, err = common.OpenFile(o.session)
	case o.output != "" && o.output != "-":
		outFile, err = common.OpenFile(o.output)
		store = outFile
	default:
		memStore = inmeminfra.NewMemStore()
		store = nil
	}
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: open session file: %v\n", err)
		return ExitUsage
	}
	if outFile != nil {
		defer outFile.Close()
	}
	if store != nil {
		defer store.Close()
	}
	var base common.EventPersistor
	var source common.EventSource
	if store != nil {
		base = store
		source = store
	} else {
		base = memStore
		source = memStore
	}
	// The run's events reach the persistor without session, agent, ID or
	// timestamp: AsSession files them into this session's log (so the store's
	// seq matches the fold's), AsAgent names the CLI as their author, and
	// MintIdentity names and times them (the FileStore refuses an anonymous
	// event). Input events already carry all of it and pass through unchanged.
	agentID := cfg.agentFile.Name
	if agentID == "" {
		agentID = "kharness-cli"
	}
	persistor := common.AsSession(sessionID, common.AsAgent(agentID, common.MintIdentity(base)))

	// The input: a positional prompt, -i lines, or a resumed session's new
	// prompt. -i lines that parse as session-log events are taken as events,
	// anything else is literal text — one user message per line.
	var inputEvents []*events.Event
	if o.input != "" && o.input != "-" || o.input == "-" && cfg.prompt == "" {
		data, err := readInput(o.inputOrDefault(cfg))
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		inputEvents, err = parseInputLines(data)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
	}
	if cfg.prompt != "" {
		inputEvents = append(inputEvents, userMessageEvent("", cfg.prompt, o.user))
	}
	if len(inputEvents) == 0 && o.session == "" {
		fmt.Fprintln(stderr, "kharness-cli: no prompt given")
		return ExitUsage
	}

	// Resume the session's history from the store; new input is persisted
	// first so the persistor assigns its sequence numbers, then the whole log
	// is replayed into the history the run works from.
	var arcID string
	_, existing, err := source.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: read session: %v\n", err)
		return ExitRun
	}
	if len(existing) > 0 {
		h0, err := history.Replay(existing)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: replay session: %v\n", err)
			return ExitRun
		}
		if len(h0.Arcs) > 0 {
			arcID = h0.Arcs[len(h0.Arcs)-1].ID
		}
	}
	if arcID == "" {
		arcID = common.NewEventID()
	}
	for _, ev := range inputEvents {
		ev.ID = common.NewEventID()
		ev.SessionID = sessionID
		ev.CorrelationID = &arcID
		ev.Timestamp = time.Now()
	}
	if len(inputEvents) > 0 {
		if _, err := persistor.Persist(ctx, inputEvents...); err != nil {
			fmt.Fprintf(stderr, "kharness-cli: append to session: %v\n", err)
			return ExitRun
		}
	}
	_, all, err := source.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: read session: %v\n", err)
		return ExitRun
	}
	h, err := history.Replay(all)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitRun
	}

	// Remote surfaces from the CLI config: each selected MCP server becomes a
	// tool source, each selected A2A agent a task source; the sources are
	// combined and handed to the agent as sets plus the composite controller
	// (WithTools/WithTasks). Sources are resolved while the agent is built, so
	// an unreachable server fails here. Auth keys resolve from the environment
	// per the W3 rule. Unselected sources are never connected.
	if err := validateSourceNames(cfg.cliFile); err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	secrets := common.SecretStore(common.EnvSecretStore{})
	webhookHandler := a2aWebhookHandler(ctx, h, persistor)
	mcpServers, err := selectedMCPServers(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	a2aAgents, err := selectedA2AAgents(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	// One cache per run for fetched source metadata: repeat builds in this
	// process serve A2A cards and MCP tool lists from them.
	cardCache := common.NewTTLCache[*a2a.AgentCard](0)
	toolCache := common.NewTTLCache[[]*mcp.Tool](0)
	var toolSrcs []agent.ToolSourceResult
	for _, s := range mcpServers {
		transport, err := mcpTransport(s)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		src, err := agent.MCPServerSource(ctx, secrets, agent.MCPServerConfig{
			Name: s.Name, Endpoint: s.URL, Transport: transport, AuthKey: s.AuthKey, Headers: s.Headers,
			Command: s.Command, Args: s.Args,
		}, toolCache)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitRun
		}
		src, err = selectTools(src, cfg.agentFile.Tools, cfg.agentFile.DeferredTools)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		if src.Tools != nil {
			toolSrcs = append(toolSrcs, src)
		}
	}
	var taskSrcs []agent.TaskSourceResult
	for _, a := range a2aAgents {
		callback, err := a2aCallback(a.Name, a.Callback)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		handler := webhookHandler
		if callback.Mode != "" && callback.Mode != agent.A2ACallbackAuto && callback.Mode != agent.A2ACallbackInProcess {
			handler = nil
		}
		src, err := agent.A2ASource(ctx, secrets, agent.A2AConfig{
			Name: a.Name, BaseURL: a.BaseURL, AuthKey: a.AuthKey, Headers: a.Headers,
			Callback:       callback,
			WebhookHandler: handler,
			StreamSink:     a2aStreamSink(persistor),
		}, cardCache)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitRun
		}
		src, err = selectTasks(src, cfg.agentFile.Tasks)
		if err != nil {
			fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
			return ExitUsage
		}
		if src.Tasks != nil {
			taskSrcs = append(taskSrcs, src)
		}
	}
	var agentOpts []agent.AgentOption
	tools, err := agent.CombineToolSources(toolSrcs...)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	if len(tools.All()) > 0 {
		agentOpts = append(agentOpts, agent.WithTools(tools))
	}
	defer stopControllers(ctx, taskSrcs)
	taskSet, taskController, err := agent.CombineTaskSources(taskSrcs...)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: %v\n", err)
		return ExitUsage
	}
	if taskSet != nil {
		agentOpts = append(agentOpts, agent.WithTasks(taskSet, taskController))
	}
	agentLoop, err := agent.NewAgentLoop(&agent.AgentConfig{SystemPrompt: cfg.agentFile.SystemPrompt, Model: model}, agentOpts...)
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: build agent: %v\n", err)
		return ExitRun
	}
	runErr := agentLoop.Run(ctx, agent.RunOptions{
		Persistor:    persistor,
		History:      h,
		ArcID:        arcID,
		LLM:          llm,
		SessionMedia: media,
	})
	if runErr != nil {
		fmt.Fprintf(stderr, "kharness-cli: run failed: %v\n", runErr)
		return ExitRun
	}

	// Render: to stdout when -o is '-' or absent and there is no session file;
	// a file output is the session log itself, already appended by the run.
	if o.session != "" {
		return ExitOK
	}
	_, evs, err := source.GetEventsForArc(ctx, common.ArcRef{SessionID: sessionID, ArcID: arcID}, common.ReadOptions{After: -1})
	if err != nil {
		fmt.Fprintf(stderr, "kharness-cli: read the run's log: %v\n", err)
		return ExitRun
	}
	render(stdout, evs, o.mode)
	return ExitOK
}

// inputOrDefault: -i, else stdin when there is no positional prompt.
func (o *options) inputOrDefault(cfg *effective) string {
	if o.input != "" {
		return o.input
	}
	return "-"
}

// parseInputLines splits input into events: a line that parses as a session-log
// event is taken as one, anything else is literal text — one user message.
func parseInputLines(data []byte) ([]*events.Event, error) {
	var out []*events.Event
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev events.Event
		if err := json.Unmarshal([]byte(line), &ev); err == nil && ev.Typ != "" {
			out = append(out, &ev)
			continue
		}
		out = append(out, userMessageEvent("", line, ""))
	}
	return out, sc.Err()
}

func userMessageEvent(id, text, user string) *events.Event {
	actor := users.Actor{UserID: user}
	return &events.Event{
		ID: id, Typ: events.UserMessageEventType, Actor: actor,
		Payload: events.UserMessagePayload{Content: []events.ContentPart{{Text: text}}, Actor: actor},
	}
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

// render writes the arc's events per the mode: final = last assistant message,
// text = every assistant message, full = everything including tool calls,
// results and errors.
func render(w io.Writer, evs []*events.Event, mode string) {
	switch mode {
	case "final":
		if text := lastAssistantText(evs); text != "" {
			fmt.Fprintln(w, text)
		}
	case "text":
		for _, ev := range evs {
			if ev.Typ == events.AssistantMessageEventType {
				if pl, ok := ev.Payload.(events.AssistantMessagePayload); ok {
					fmt.Fprintln(w, pl.Content)
				}
			}
		}
	case "full":
		for _, ev := range evs {
			renderEvent(w, ev)
		}
	}
}

// contentText renders content parts as text (media parts show as references).
func contentText(parts []events.ContentPart) string {
	var sb strings.Builder
	for _, p := range parts {
		if p.Text != "" {
			sb.WriteString(p.Text)
		} else if p.Media != nil {
			sb.WriteString("[media]")
		}
	}
	return sb.String()
}

func renderEvent(w io.Writer, ev *events.Event) {
	switch ev.Typ {
	case events.UserMessageEventType:
		if pl, ok := ev.Payload.(events.UserMessagePayload); ok {
			fmt.Fprintf(w, "user: %s\n", contentText(pl.Content))
		}
	case events.AssistantMessageEventType:
		if pl, ok := ev.Payload.(events.AssistantMessagePayload); ok {
			fmt.Fprintf(w, "assistant: %s\n", pl.Content)
		}
	case events.ToolCallEventType:
		if pl, ok := ev.Payload.(events.ToolCallPayload); ok {
			fmt.Fprintf(w, "tool call: %s %v\n", pl.ToolName, pl.Args)
		}
	case events.ToolResultEventType:
		if pl, ok := ev.Payload.(events.ToolResultPayload); ok {
			fmt.Fprintf(w, "tool result: %v (error=%v)\n", pl.Result, pl.IsError)
		}
	default:
		fmt.Fprintf(w, "%s\n", ev.Typ)
	}
}
