// This file holds FileMediaStore: media bytes kept as files under one
// directory, one subdirectory per namespace, so a single-process deployment
// (a CLI, a test) holds media without standing anything up. A service uses
// an object store instead, behind the same MediaStoreProvider contract.
//
// A namespace is a subdirectory of the root: Store(ns) confines the returned
// store to root/ns, and a key containing a separator or traversal is
// refused, so a scoped store cannot read outside its namespace.
package common

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// FileMediaStore is a MediaStore over one directory.
type FileMediaStore struct {
	dir string
	mu  sync.Mutex
}

// NewFileMediaStore returns a store over dir, creating it if needed.
func NewFileMediaStore(dir string) (*FileMediaStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", dir, err)
	}
	return &FileMediaStore{dir: dir}, nil
}

// Put writes data to a fresh file and returns its key (the file's name).
func (s *FileMediaStore) Put(_ context.Context, data []byte, mime string) (string, error) {
	key := newMediaKey(data)
	if err := validateMediaKey(key); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.dir, key)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", fmt.Errorf("move %s into place: %w", tmp, err)
	}
	// The mime type rides beside the bytes in a sidecar, so Get can return
	// it without the caller recording it.
	if err := os.WriteFile(path+".mime", []byte(mime), 0o600); err != nil {
		return "", fmt.Errorf("write %s: %w", path+".mime", err)
	}
	return key, nil
}

// Get reads the bytes and mime type stored under key.
func (s *FileMediaStore) Get(_ context.Context, key string) ([]byte, string, error) {
	if err := validateMediaKey(key); err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(filepath.Join(s.dir, key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", fmt.Errorf("no media under key %q", key)
	}
	if err != nil {
		return nil, "", fmt.Errorf("read media %q: %w", key, err)
	}
	mime, err := os.ReadFile(filepath.Join(s.dir, key+".mime"))
	if errors.Is(err, os.ErrNotExist) {
		mime = []byte("application/octet-stream")
	} else if err != nil {
		return nil, "", fmt.Errorf("read mime of %q: %w", key, err)
	}
	return data, strings.TrimSpace(string(mime)), nil
}

// FileMediaStoreProvider mints FileMediaStores confined to a namespace: each
// namespace is a subdirectory of the root.
type FileMediaStoreProvider struct {
	root string
	mu   sync.Mutex
}

// NewFileMediaStoreProvider returns a provider whose namespaces are
// subdirectories of root, created on first use.
func NewFileMediaStoreProvider(root string) (*FileMediaStoreProvider, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", root, err)
	}
	return &FileMediaStoreProvider{root: root}, nil
}

// Store returns the store for one namespace: the subdirectory named by it.
// The namespace must itself be a single path element.
func (p *FileMediaStoreProvider) Store(namespace string) (MediaStore, error) {
	if err := validateMediaKey(namespace); err != nil {
		return nil, fmt.Errorf("namespace: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return NewFileMediaStore(filepath.Join(p.root, namespace))
}
