package common

import (
	"context"
	"path/filepath"
	"testing"
)

func TestMemMediaStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := NewMemMediaStore()
	key, err := store.Put(ctx, []byte("png-bytes"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	data, mime, err := store.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(data) != "png-bytes" || mime != "image/png" {
		t.Errorf("got %q %q, want the stored bytes and mime", data, mime)
	}
}

func TestMemMediaStoreProviderScopesNamespaces(t *testing.T) {
	ctx := context.Background()
	provider := NewMemMediaStoreProvider()
	a, err := provider.Store("session-a")
	if err != nil {
		t.Fatalf("Store(a): %v", err)
	}
	b, err := provider.Store("session-b")
	if err != nil {
		t.Fatalf("Store(b): %v", err)
	}
	key, err := a.Put(ctx, []byte("a-bytes"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, _, err := b.Get(ctx, key); err == nil {
		t.Error("session-b read session-a's key, want an error")
	}
	if _, _, err := a.Get(ctx, key); err != nil {
		t.Errorf("session-a could not read its own key: %v", err)
	}
	if _, err := provider.Store(""); err == nil {
		t.Error("empty namespace accepted, want an error")
	}
}

func TestMediaStoreRejectsEscapingKeys(t *testing.T) {
	ctx := context.Background()
	store := NewMemMediaStore()
	for _, key := range []string{"../other", "a/b", `a\b`, ".."} {
		if _, err := store.Put(ctx, []byte("x"), "image/png"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, _, err := store.Get(ctx, key); err == nil {
			t.Errorf("Get(%q) succeeded, want an escape error", key)
		}
	}
}

func TestPrefixMediaStoreProviderDecoratesNamespaces(t *testing.T) {
	base := NewMemMediaStoreProvider()
	prefixed := PrefixMediaStoreProvider(base, "media/")
	ctx := context.Background()
	store, err := prefixed.Store("session-a")
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	if _, err := store.Put(ctx, []byte("x"), "image/png"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	raw, err := base.Store("media/session-a")
	if err != nil {
		t.Fatalf("base Store: %v", err)
	}
	keys := 0
	_ = keys
	// The prefixed store and the base store for the decorated namespace are
	// the same namespace, so a put through one is visible to the other.
	if _, _, err := raw.Get(ctx, mustOnlyKey(t, store, ctx)); err != nil {
		t.Errorf("base store could not read the prefixed store's key: %v", err)
	}
}

func mustOnlyKey(t *testing.T, store MediaStore, ctx context.Context) string {
	t.Helper()
	key, err := store.Put(ctx, []byte("probe"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	return key
}

func TestFileMediaStoreProviderNamespacesByDirectory(t *testing.T) {
	ctx := context.Background()
	provider, err := NewFileMediaStoreProvider(filepath.Join(t.TempDir(), "media"))
	if err != nil {
		t.Fatalf("NewFileMediaStoreProvider: %v", err)
	}
	a, err := provider.Store("session-a")
	if err != nil {
		t.Fatalf("Store(a): %v", err)
	}
	b, err := provider.Store("session-b")
	if err != nil {
		t.Fatalf("Store(b): %v", err)
	}
	key, err := a.Put(ctx, []byte("img"), "image/png")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	data, mime, err := a.Get(ctx, key)
	if err != nil || string(data) != "img" || mime != "image/png" {
		t.Errorf("Get = %q %q %v, want the stored bytes", data, mime, err)
	}
	if _, _, err := b.Get(ctx, key); err == nil {
		t.Error("session-b read session-a's key, want an error")
	}
	if _, err := provider.Store("../escape"); err == nil {
		t.Error("namespace ../escape accepted, want an error")
	}
}
