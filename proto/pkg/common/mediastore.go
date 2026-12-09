package common

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// This file holds the media storage contract: a MediaStore holds bytes under
// opaque keys, and a MediaStoreProvider mints stores confined to one
// namespace. The two are separate so that a consumer holding a MediaStore
// cannot re-scope it — a MediaStore has no method that mints another store.
//
// The event log carries media by reference (events.MediaRef) and never bytes;
// the namespace a store is confined to is chosen by the caller of the
// provider (the worker passes the session ID), and what a namespace means —
// key prefix, bucket, tenant column — is the backend's to decide. The
// framework imposes no key structure: where one backend serves several
// namespaces, the wiring decorates the provider with PrefixMediaStoreProvider.

// MediaStore is one namespace's view of media: it can put and get keys, and
// it has no way to escape its own namespace.
type MediaStore interface {
	// Put stores data under a fresh key and returns the key. The key is
	// opaque to the caller.
	Put(ctx context.Context, data []byte, mime string) (key string, err error)

	// Get returns the bytes and mime type stored under key. A key from
	// outside the store's namespace is an error, not a miss.
	Get(ctx context.Context, key string) (data []byte, mime string, err error)
}

// MediaStoreProvider mints stores confined to a namespace. It is held by the
// wiring layer only — the worker and the API service — and is never handed
// to a consumer, so a consumer cannot re-scope.
type MediaStoreProvider interface {
	// Store returns the store for one namespace. The namespace is an opaque
	// string to the framework; the backend decides what it means.
	Store(namespace string) (MediaStore, error)
}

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

// MemMediaStore and MemMediaStoreProvider, the in-memory implementations of
// these contracts, live in the inmeminfra module.

// PrefixMediaStoreProvider decorates a provider so that every namespace it
// mints is prefixed, for a backend shared by several concerns (media and
// something else under the same root). The framework itself passes bare
// namespaces; this exists for the wiring, not for the agent.
func PrefixMediaStoreProvider(base MediaStoreProvider, prefix string) MediaStoreProvider {
	return prefixMediaStoreProvider{base: base, prefix: prefix}
}

type prefixMediaStoreProvider struct {
	base   MediaStoreProvider
	prefix string
}

// Store returns the base provider's store for prefix+namespace.
func (p prefixMediaStoreProvider) Store(namespace string) (MediaStore, error) {
	return p.base.Store(p.prefix + namespace)
}
