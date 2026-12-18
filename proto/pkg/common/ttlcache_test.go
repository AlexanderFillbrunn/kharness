package common

import (
	"testing"
	"time"
)

func TestTTLCacheFreshThenStale(t *testing.T) {
	c := NewTTLCache[string](time.Millisecond)
	if _, fresh := c.Get("k"); fresh {
		t.Error("empty cache returned fresh")
	}
	if c.Has("k") {
		t.Error("empty cache Has(k)")
	}
	c.Set("k", "v")
	if v, fresh := c.Get("k"); !fresh || v != "v" {
		t.Errorf("after Set = (%q, %v), want (v, true)", v, fresh)
	}
	time.Sleep(5 * time.Millisecond)
	v, fresh := c.Get("k")
	if fresh || v != "v" || !c.Has("k") {
		t.Errorf("after TTL = (%q, fresh=%v, has=%v), want the stale value", v, fresh, c.Has("k"))
	}
	c.Set("k", "v2")
	if v, fresh := c.Get("k"); !fresh || v != "v2" {
		t.Errorf("after re-Set = (%q, %v), want (v2, true)", v, fresh)
	}
}

func TestTTLCacheDefaultTTL(t *testing.T) {
	c := NewTTLCache[int](0)
	if c.ttl != DefaultCacheTTL {
		t.Errorf("ttl = %v, want the default %v", c.ttl, DefaultCacheTTL)
	}
}
