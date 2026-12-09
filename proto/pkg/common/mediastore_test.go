package common

import (
	"context"
	"path/filepath"
	"testing"
)

// The in-memory media store and provider (MemMediaStore,
// MemMediaStoreProvider) and their tests, including the
// PrefixMediaStoreProvider decoration test that uses them as the base, live
// in the inmeminfra module.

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
