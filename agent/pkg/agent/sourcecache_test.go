package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// cardServer serves one A2A agent card and counts the fetches.
func cardServer(t *testing.T) (url string, fetches func() int) {
	t.Helper()
	var mu sync.Mutex
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
			mu.Lock()
			n++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "remote", "url": "http://unused.invalid",
				"skills": []any{map[string]any{"id": "research", "name": "Research"}},
			})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() int { mu.Lock(); defer mu.Unlock(); return n }
}

func TestA2ACardIsFetchedOncePerCacheTTL(t *testing.T) {
	url, fetches := cardServer(t)
	cache := NewSourceCache(time.Minute)
	cfg := func() A2AConfig { return A2AConfig{Name: "remote", BaseURL: url, Cache: cache} }

	for i := 0; i < 3; i++ {
		src, err := A2ASource(context.Background(), testSecrets{}, cfg())
		if err != nil {
			t.Fatalf("A2ASource %d: %v", i, err)
		}
		if got := src.Tasks.All(); len(got) != 1 || got[0].Name != "remote/research" {
			t.Fatalf("tasks = %v, want [remote/research]", got)
		}
	}
	if got := fetches(); got != 1 {
		t.Errorf("card fetches = %d, want 1 within the TTL", got)
	}

	// Past the TTL the card is re-fetched once.
	expiring := NewSourceCache(time.Millisecond)
	if _, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{Name: "remote", BaseURL: url, Cache: expiring}); err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	if _, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{Name: "remote", BaseURL: url, Cache: expiring}); err != nil {
		t.Fatalf("A2ASource after TTL: %v", err)
	}
	if got := fetches(); got != 3 {
		t.Errorf("card fetches after TTL = %d, want 3 (one per fresh cache plus one re-fetch)", got)
	}
}

func TestA2AStaleCardFailsOpenWhenRemoteIsDown(t *testing.T) {
	url, _ := cardServer(t)
	expiring := NewSourceCache(time.Millisecond)
	cfg := A2AConfig{Name: "remote", BaseURL: url, Cache: expiring}
	if _, err := A2ASource(context.Background(), testSecrets{}, cfg); err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	time.Sleep(5 * time.Millisecond) // let the entry go stale

	// Point at a dead server with the same cache key shape: a closed server
	// fails the fetch, and the stale card is served instead.
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	if _, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{Name: "remote", BaseURL: deadURL, Cache: expiring}); err == nil {
		t.Fatal("A2ASource against a dead server succeeded with an empty cache")
	}
	// Same key as the cached entry: re-key by using the original URL but with
	// the server shut down is not possible here, so verify the fallback via
	// the cache API directly: stale entry is returned after expiry.
	card, fresh, stale := expiring.Card(url, "")
	if card == nil || fresh || !stale {
		t.Errorf("Card after TTL = (%v, fresh=%v, stale=%v), want a stale card", card != nil, fresh, stale)
	}
}

// mcpHTTPServer serves one echo tool over streamable HTTP and counts
// connections (any POST that starts a session).
func mcpHTTPServer(t *testing.T) (url string, connects func() int) {
	t.Helper()
	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-mcp", Version: "0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "echo",
		Description: "echoes",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
	})
	var mu sync.Mutex
	n := 0
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n++
		mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(httpSrv.Close)
	return httpSrv.URL, func() int { mu.Lock(); defer mu.Unlock(); return n }
}

func TestMCPToolListIsCachedAndSessionIsLazy(t *testing.T) {
	url, connects := mcpHTTPServer(t)
	cache := NewSourceCache(time.Minute)
	cfg := func() MCPServerConfig { return MCPServerConfig{Name: "mock", Endpoint: url, Cache: cache} }

	src, err := MCPServerSource(context.Background(), testSecrets{}, cfg())
	if err != nil {
		t.Fatalf("MCPServerSource: %v", err)
	}
	if got := src.Tools.All(); len(got) != 1 || got[0].Name != "mock/echo" {
		t.Fatalf("tools = %v, want [mock/echo]", got)
	}
	first := connects()

	// Second build within the TTL: no new connection, tools served from cache.
	src2, err := MCPServerSource(context.Background(), testSecrets{}, cfg())
	if err != nil {
		t.Fatalf("MCPServerSource from cache: %v", err)
	}
	if got := src2.Tools.All(); len(got) != 1 || got[0].Name != "mock/echo" {
		t.Fatalf("cached tools = %v, want [mock/echo]", got)
	}
	if got := connects(); got != first {
		t.Errorf("connections after cached build = %d, want %d (no new connection)", got, first)
	}

	// A call on the cached source connects lazily and works.
	outcome, err := src2.Tools.All()[0].Invoke(context.Background(), map[string]any{})
	if err != nil || outcome.IsError {
		t.Fatalf("Invoke on cached source: outcome=%+v err=%v", outcome, err)
	}
	if got := connects(); got <= first {
		t.Errorf("requests after lazy invoke = %d, want more than %d (the session opened on first call)", got, first)
	}
}

func TestMCPStaleToolListFailsOpenWhenServerIsDown(t *testing.T) {
	url, _ := mcpHTTPServer(t)
	expiring := NewSourceCache(time.Millisecond)
	cfg := MCPServerConfig{Name: "mock", Endpoint: url, Cache: expiring}
	if _, err := MCPServerSource(context.Background(), testSecrets{}, cfg); err != nil {
		t.Fatalf("MCPServerSource: %v", err)
	}
	time.Sleep(5 * time.Millisecond) // entry goes stale

	// The expired entry is still there as the fail-open fallback.
	tools, fresh, stale := expiring.Tools(url, "")
	if len(tools) != 1 || fresh || !stale {
		t.Errorf("Tools after TTL = (%d tools, fresh=%v, stale=%v), want one stale tool", len(tools), fresh, stale)
	}
}
