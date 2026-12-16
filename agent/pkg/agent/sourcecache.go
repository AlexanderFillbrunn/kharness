package agent

import (
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// DefaultSourceCacheTTL is how long a fetched A2A card or MCP tool list is
// served without re-fetching when no TTL is given.
const DefaultSourceCacheTTL = 5 * time.Minute

type cacheEntry[T any] struct {
	value   T
	fetched time.Time
}

// SourceCache caches fetched source metadata — A2A agent cards and MCP tool
// lists — with a TTL, keyed by endpoint and auth-key name, so repeat builds
// in one process don't re-fetch them. An expired entry stays available as
// stale: a failed re-fetch falls back to it (fail-open), so a remote that is
// down doesn't break agent construction.
type SourceCache struct {
	ttl   time.Duration
	mu    sync.Mutex
	cards map[string]cacheEntry[*a2a.AgentCard]
	tools map[string]cacheEntry[[]*mcp.Tool]
}

// NewSourceCache returns a cache with the given TTL; ttl <= 0 uses
// DefaultSourceCacheTTL. A nil *SourceCache disables caching at the source.
func NewSourceCache(ttl time.Duration) *SourceCache {
	if ttl <= 0 {
		ttl = DefaultSourceCacheTTL
	}
	return &SourceCache{
		ttl:   ttl,
		cards: map[string]cacheEntry[*a2a.AgentCard]{},
		tools: map[string]cacheEntry[[]*mcp.Tool]{},
	}
}

// Card returns the cached card for the key. fresh means the entry is within
// the TTL; stale means it is expired but kept as a fail-open fallback.
func (c *SourceCache) Card(baseURL, authKey string) (card *a2a.AgentCard, fresh, stale bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.cards[baseURL+"|"+authKey]
	if !ok {
		return nil, false, false
	}
	if time.Since(e.fetched) <= c.ttl {
		return e.value, true, false
	}
	return e.value, false, true
}

// SetCard stores a fetched card under the key.
func (c *SourceCache) SetCard(baseURL, authKey string, card *a2a.AgentCard) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cards[baseURL+"|"+authKey] = cacheEntry[*a2a.AgentCard]{value: card, fetched: time.Now()}
}

// Tools returns the cached tool list for the key, fresh or stale as Card.
func (c *SourceCache) Tools(endpoint, authKey string) (tools []*mcp.Tool, fresh, stale bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.tools[endpoint+"|"+authKey]
	if !ok {
		return nil, false, false
	}
	if time.Since(e.fetched) <= c.ttl {
		return e.value, true, false
	}
	return e.value, false, true
}

// SetTools stores a fetched tool list under the key.
func (c *SourceCache) SetTools(endpoint, authKey string, tools []*mcp.Tool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tools[endpoint+"|"+authKey] = cacheEntry[[]*mcp.Tool]{value: tools, fetched: time.Now()}
}
