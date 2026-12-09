package inmeminfra

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// validateMediaKey refuses keys that could escape a namespace when a backend
// namespaces by prefix: no separators, no traversal.
func validateMediaKey(key string) error {
	if key == "" {
		return errors.New("empty media key")
	}
	if strings.ContainsAny(key, "/\\") || strings.Contains(key, "..") {
		return fmt.Errorf("media key %q escapes its namespace", key)
	}
	return nil
}

// newMediaKey mints a fresh opaque key: random, so two puts of the same bytes
// do not collide, with the content's digest in it so a ref is checkable.
func newMediaKey(data []byte) string {
	sum := sha256.Sum256(data)
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(rnd[:]) + "-" + hex.EncodeToString(sum[:8])
}

// MemMediaStore is an in-memory MediaStore over one namespace, for tests and
// single-process tools.
type MemMediaStore struct {
	mu    sync.Mutex
	items map[string]memMediaItem
}

type memMediaItem struct {
	data []byte
	mime string
}

// NewMemMediaStore returns an empty in-memory store over one namespace.
func NewMemMediaStore() *MemMediaStore {
	return &MemMediaStore{items: map[string]memMediaItem{}}
}

// Put stores data under a fresh key.
func (s *MemMediaStore) Put(_ context.Context, data []byte, mime string) (string, error) {
	key := newMediaKey(data)
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := make([]byte, len(data))
	copy(stored, data)
	s.items[key] = memMediaItem{data: stored, mime: mime}
	return key, nil
}

// Get returns the bytes stored under key.
func (s *MemMediaStore) Get(_ context.Context, key string) ([]byte, string, error) {
	if err := validateMediaKey(key); err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[key]
	if !ok {
		return nil, "", fmt.Errorf("no media under key %q", key)
	}
	return item.data, item.mime, nil
}

// MemMediaStoreProvider mints in-memory stores confined to a namespace: each
// namespace gets its own MemMediaStore, so a scoped store cannot read another
// namespace's keys at all.
type MemMediaStoreProvider struct {
	mu     sync.Mutex
	stores map[string]*MemMediaStore
}

// NewMemMediaStoreProvider returns a provider whose namespaces are separate
// in-memory stores.
func NewMemMediaStoreProvider() *MemMediaStoreProvider {
	return &MemMediaStoreProvider{stores: map[string]*MemMediaStore{}}
}

// Store returns the in-memory store for one namespace.
func (p *MemMediaStoreProvider) Store(namespace string) (common.MediaStore, error) {
	if namespace == "" {
		return nil, errors.New("empty media namespace")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	store, ok := p.stores[namespace]
	if !ok {
		store = NewMemMediaStore()
		p.stores[namespace] = store
	}
	return store, nil
}
