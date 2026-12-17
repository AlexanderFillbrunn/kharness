package common

import (
	"sync"
	"time"
)

// DefaultCacheTTL is how long a cached value is fresh when no TTL is given.
const DefaultCacheTTL = 5 * time.Minute

type cacheEntry[T any] struct {
	value   T
	fetched time.Time
}

// TTLCache caches values under string keys with a TTL. Get returns the value
// and whether it is still fresh; a non-fresh value is the stale fallback, kept
// so a failed re-fetch can fall back to it (fail-open).
type TTLCache[T any] struct {
	ttl     time.Duration
	mu      sync.Mutex
	entries map[string]cacheEntry[T]
}

// NewTTLCache returns an empty cache with the given TTL; ttl <= 0 uses
// DefaultCacheTTL.
func NewTTLCache[T any](ttl time.Duration) *TTLCache[T] {
	if ttl <= 0 {
		ttl = DefaultCacheTTL
	}
	return &TTLCache[T]{ttl: ttl, entries: map[string]cacheEntry[T]{}}
}

// Get returns the cached value for key and whether it is fresh. A missing
// key returns the zero value and false; an expired one returns its value and
// false, so callers can tell stale apart from absent by comparing to the
// zero value or by calling Has.
func (c *TTLCache[T]) Get(key string) (value T, fresh bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return value, false
	}
	return e.value, time.Since(e.fetched) <= c.ttl
}

// Has reports whether key has any entry, fresh or stale.
func (c *TTLCache[T]) Has(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.entries[key]
	return ok
}

// Set stores value under key, marked fetched now.
func (c *TTLCache[T]) Set(key string, value T) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = cacheEntry[T]{value: value, fetched: time.Now()}
}
