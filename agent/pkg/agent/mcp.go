package agent

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// This file bridges one MCP server into a tool source: MCPServerSource
// connects to the server, lists its tools once at build — one agent offers
// one consistent tool list, the way one arc sees one consistent agent — and
// offers them named "<server name>/<tool>", so the existing name-collision
// checks in NewAgentLoop apply to remote names unchanged. The tool list is
// fixed for the agent's lifetime; a server that changes its list needs a
// rebuilt agent.
//
// Logging follows docs/LOGGING.md: lines carry the server and tool names and
// outcomes only, never arguments or results.

// MCPServerConfig configures one MCP server whose tools an agent offers.
type MCPServerConfig struct {
	// Name identifies the server in errors and log lines.
	Name string `yaml:"name"`

	// Endpoint is the server's streamable HTTP endpoint. Ignored when
	// Transport is set.
	Endpoint string `yaml:"endpoint"`

	// Command and Args run a local stdio server; the CLI builds the
	// CommandTransport from them. They also key the tool-list cache, so a
	// cached list is only served for the same command line.
	Command string   `yaml:"command"`
	Args    []string `yaml:"args"`

	// Transport is an optional custom transport (stdio, SSE, in-memory), for
	// servers that are not streamable-HTTP or for tests.
	Transport mcp.Transport `yaml:"-"`

	// HTTPClient is the client for HTTP transports. When nil, one is built
	// with a transport that resolves AuthKey per request and adds Headers;
	// pass one to control TLS, proxies, timeouts — a given client gets no
	// injected auth.
	HTTPClient *http.Client `yaml:"-"`

	// AuthKey names the secret the bearer token is resolved from, per actor
	// on the calling request's context, via the SecretStore given to WithMCP:
	// the handshake uses the building actor's token, every tool call the
	// calling run's. The token itself never appears in the config.
	AuthKey string `yaml:"auth_key"`

	// Headers are sent on every request, after AuthToken.
	Headers map[string]string `yaml:"headers"`

	// ConnectTimeout bounds the connect and the initial tool listing. Zero
	// means DefaultMCPConnectTimeout.
	ConnectTimeout time.Duration `yaml:"connect_timeout"`

	// Logger receives the bridge's records, tagged component=mcp. Nil means
	// slog.Default().
	Logger *slog.Logger `yaml:"-"`
}

// DefaultMCPConnectTimeout is how long WithMCP waits for the server to
// answer the initialize handshake and the tool listing.
const DefaultMCPConnectTimeout = 10 * time.Second

// ToolSourceResult is one tool source built by its factory: the prefix its
// tools are named under and the tools themselves, each carrying the source's
// controller.
type ToolSourceResult struct {
	Prefix string
	Tools  ToolSet
}

// CombineToolSources presents several tool sources as one flat set; a tool
// name two sources produce is an error, since the model picks by name and the
// agent routes by name.
func CombineToolSources(srcs ...ToolSourceResult) (ToolSet, error) {
	sets := make([]ToolSet, 0, len(srcs))
	for _, src := range srcs {
		sets = append(sets, src.Tools)
	}
	return common.Merge[*Tool](sets...)
}

// MCPServerSource builds one MCP server as a tool source: its tools are
// offered as "<name>/<tool>". The server is contacted while the source is
// built, so an unreachable server or a name collision with a local tool fails
// the build rather than a run. The session lives as long as the agent; the
// AuthKey token is resolved per request for the calling actor, so a cached
// agent still calls as whoever is calling.
// MCPServerSource builds one MCP server as a tool source. cache, when non-nil
// and the server is endpoint-based, serves the tool list without connecting
// within its TTL (the session then opens lazily on the first call); a stale
// entry is the fallback when the server is down.
func MCPServerSource(ctx context.Context, secrets common.SecretStore, cfg MCPServerConfig, cache *common.TTLCache[[]*mcp.Tool]) (ToolSourceResult, error) {
	return connectMCP(ctx, secrets, cfg, cache)
}

// headerTransport resolves the auth key on every request, for the actor on
// that request's context, and adds the configured headers. The token is never
// baked in at connect: the handshake resolves the building actor's token
// once, and each tool call resolves the calling run's actor's, so an agent
// cached across runs still calls as whoever is calling.
type headerTransport struct {
	base    http.RoundTripper
	secrets common.SecretStore
	authKey string
	headers map[string]string
}

func (t *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	if t.authKey != "" {
		token, err := t.secrets.Get(r.Context(), t.authKey)
		if err != nil {
			return nil, fmt.Errorf("resolve %q for actor %s: %w", t.authKey, users.ActorFrom(r.Context()).String(), err)
		}
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
	}
	for k, v := range t.headers {
		r.Header.Set(k, v)
	}
	return t.base.RoundTrip(r)
}

// connectMCP dials the server and lists its tools once.
// cacheKey keys a source's cached metadata by endpoint and auth-key name.
func cacheKey(endpoint, authKey string) string { return endpoint + "|" + authKey }

// mcpCacheKey keys an MCP server's cached tool list: by endpoint for remote
// servers, by the full command line for stdio ones.
func mcpCacheKey(cfg MCPServerConfig) string {
	if cfg.Endpoint != "" {
		return cacheKey(cfg.Endpoint, cfg.AuthKey)
	}
	return cacheKey("stdio:"+cfg.Command+" "+strings.Join(cfg.Args, " "), cfg.AuthKey)
}

func connectMCP(ctx context.Context, secrets common.SecretStore, cfg MCPServerConfig, cache *common.TTLCache[[]*mcp.Tool]) (ToolSourceResult, error) {
	// The build-time gate: the handshake and the initial listing run under
	// the building actor's token, so a missing credential or an unreachable
	// server fails the build rather than a run. Calls resolve their own token
	// per request — see headerTransport.
	if _, err := resolveAuth(ctx, secrets, cfg.AuthKey); err != nil {
		return ToolSourceResult{}, err
	}
	if cfg.Name == "" {
		return ToolSourceResult{}, fmt.Errorf("an MCP server needs a name")
	}
	logger := resolveLogger(ctx, cfg.Logger).With("component", "mcp", "server", cfg.Name)

	httpClient := cfg.HTTPClient
	if httpClient == nil && (cfg.AuthKey != "" || len(cfg.Headers) > 0) {
		httpClient = &http.Client{Transport: &headerTransport{
			base: http.DefaultTransport, secrets: secrets, authKey: cfg.AuthKey, headers: cfg.Headers,
		}}
	}
	transport := cfg.Transport
	if transport == nil {
		if cfg.Endpoint == "" {
			return ToolSourceResult{}, fmt.Errorf("MCP server %s names no endpoint and no transport", cfg.Name)
		}
		transport = &mcp.StreamableClientTransport{
			Endpoint:   cfg.Endpoint,
			HTTPClient: httpClient,
			// The tool list is read once at connect, so the standalone SSE
			// stream would only hold a connection open for list-change
			// notifications nobody acts on.
			DisableStandaloneSSE: true,
		}
	}

	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = DefaultMCPConnectTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Remote (endpoint) and stdio (command) servers are cacheable; a custom
	// Transport (SSE, in-memory, tests) is always connected directly.
	cacheable := cache != nil && cfg.Transport == nil && (cfg.Endpoint != "" || cfg.Command != "")
	// listed holds the cached tool list, fresh or stale: a fresh one is used
	// as is, a stale one is re-listed and only kept if that fails.
	var listed *mcp.ListToolsResult
	fresh := false
	key := mcpCacheKey(cfg)
	if cacheable {
		var tools []*mcp.Tool
		tools, fresh = cache.Get(key)
		if fresh {
			listed = &mcp.ListToolsResult{Tools: tools}
			logger.InfoContext(ctx, "MCP tool list served from cache", "endpoint", cfg.Endpoint)
		} else if tools != nil {
			listed = &mcp.ListToolsResult{Tools: tools}
			logger.WarnContext(ctx, "cached MCP tool list is stale, re-listing", "endpoint", cfg.Endpoint)
		}
	}

	client := mcp.NewClient(&mcp.Implementation{Name: "kharness", Version: "dev"}, nil)
	provider := &mcpToolProvider{
		client:    client,
		transport: transport,
		prefix:    cfg.Name + "/",
		logger:    logger,
	}
	if !fresh {
		session, err := client.Connect(ctx, transport, nil)
		if err != nil {
			if listed != nil {
				logger.WarnContext(ctx, "MCP server unreachable, serving the stale cached tool list", "error", err)
			} else {
				return ToolSourceResult{}, fmt.Errorf("connect MCP server %s: %w", cfg.Name, err)
			}
		} else {
			fresh, err := session.ListTools(ctx, nil)
			if err != nil {
				_ = session.Close()
				if listed != nil {
					logger.WarnContext(ctx, "list tools failed, serving the stale cached tool list", "error", err)
				} else {
					return ToolSourceResult{}, fmt.Errorf("list tools of MCP server %s: %w", cfg.Name, err)
				}
			} else {
				listed = fresh
				provider.session = session
				if cacheable {
					cache.Set(key, listed.Tools)
				}
			}
		}
	}

	prefix := cfg.Name + "/"
	for _, tool := range listed.Tools {
		offered := *tool
		offered.Name = prefix + tool.Name
		provider.tools = append(provider.tools, &offered)
	}
	logger.InfoContext(ctx, "MCP server connected", "tools", len(provider.tools))
	tools := make([]*Tool, 0, len(provider.tools))
	for _, meta := range provider.tools {
		decl := toolFromMCP(meta)
		decl.Dispatcher = common.BindToolController(provider.dispatch, meta.Name)
		tools = append(tools, &decl)
	}
	return ToolSourceResult{Prefix: cfg.Name, Tools: NewToolSet(tools)}, nil
}

// mcpToolProvider is one MCP server's tools as a ToolProvider: the list the
// model is offered is the one read at connect, and a call by name goes to the
// session under the name the server knows — the prefix is stored, not a
// per-tool map, and stripped on the way out.
type mcpToolProvider struct {
	sessionMu sync.Mutex
	session   *mcp.ClientSession
	client    *mcp.Client
	transport mcp.Transport
	tools     []*mcp.Tool
	prefix    string
	logger    *slog.Logger
}

// ensureSession returns the provider's session, connecting lazily on first
// use where the tool list came from the cache and no session was opened at
// build.
func (p *mcpToolProvider) ensureSession(ctx context.Context) (*mcp.ClientSession, error) {
	p.sessionMu.Lock()
	defer p.sessionMu.Unlock()
	if p.session != nil {
		return p.session, nil
	}
	session, err := p.client.Connect(ctx, p.transport, nil)
	if err != nil {
		return nil, err
	}
	p.session = session
	return session, nil
}

func (p *mcpToolProvider) All() []*mcp.Tool { return p.tools }

// original strips the prefix and reports whether the offered tool exists.
func (p *mcpToolProvider) original(name string) (string, bool) {
	remote, ok := strings.CutPrefix(name, p.prefix)
	if !ok {
		return "", false
	}
	for _, tool := range p.tools {
		if tool.Name == name {
			return remote, true
		}
	}
	return "", false
}

func (p *mcpToolProvider) Get(name string) (*mcp.Tool, bool) {
	if _, ok := p.original(name); !ok {
		return nil, false
	}
	for _, tool := range p.tools {
		if tool.Name == name {
			return tool, true
		}
	}
	return nil, false
}

// Invoke runs the remote tool. The returned error means the call could not be
// made; a tool reporting its own failure returns an IsError outcome, the
// distinction MCP draws and ToolRegistry.Invoke keeps.
// dispatch runs a call by full prefixed name: the prefix is stripped and the
// call goes to the session under the name the server knows.
func (p *mcpToolProvider) dispatch(ctx context.Context, name string, args any) (ToolOutcome, error) {
	remote, ok := p.original(name)
	if !ok {
		return ToolOutcome{}, fmt.Errorf("tool not registered: %s", name)
	}
	p.logger.DebugContext(ctx, "MCP tool invoked", "tool", name)
	session, err := p.ensureSession(ctx)
	if err != nil {
		p.logger.WarnContext(ctx, "MCP session could not be opened", "tool", name, "error", err)
		return ToolOutcome{}, fmt.Errorf("connect for call %s: %w", name, err)
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: remote, Arguments: args})
	if err != nil {
		p.logger.WarnContext(ctx, "MCP tool call failed", "tool", name, "error", err)
		return ToolOutcome{}, fmt.Errorf("call %s: %w", name, err)
	}
	if result == nil {
		return ToolOutcome{}, fmt.Errorf("tool %s returned no result", name)
	}
	return ToolOutcome{Result: resultValue(result), IsError: result.IsError}, nil
}

// resolveAuth resolves the bearer token from the auth key for the actor in
// ctx. It is the build-time gate only: the handshake and the initial listing
// run under it, while calls resolve their own token per request (see
// headerTransport). An empty key means no auth. The token never leaves this
// function's caller's transport.
func resolveAuth(ctx context.Context, secrets common.SecretStore, key string) (string, error) {
	if key == "" {
		return "", nil
	}
	if secrets == nil {
		return "", fmt.Errorf("auth key %q named but no secret store given", key)
	}
	return secrets.Get(ctx, key)
}
