package common

import (
	"fmt"
	"slices"
)

// Named is a feature item with a name: a tool, skill or task kind.
type Named interface {
	GetName() string
}

// Set is a read-only collection of named feature items: the kinds a source
// holds, offered and looked up by name.
type Set[T Named] interface {
	// All returns every item, sorted by name, so that two requests built
	// from the same set carry the same items in the same order.
	All() []T
	// Get returns one item by name.
	Get(name string) (T, bool)
}

// NewSet presents a plain slice as a Set.
func NewSet[T Named](items []T) Set[T] {
	byName := make(map[string]T, len(items))
	for _, item := range items {
		byName[item.GetName()] = item
	}
	return set[T](byName)
}

type set[T Named] map[string]T

func (s set[T]) All() []T {
	names := make([]string, 0, len(s))
	for name := range s {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]T, 0, len(s))
	for _, name := range names {
		out = append(out, s[name])
	}
	return out
}

func (s set[T]) Get(name string) (T, bool) {
	item, ok := s[name]
	return item, ok
}

// Merge unions several sets into one through a SetBuilder, so an item name
// two of the sets hold is an error rather than a silent overwrite.
func Merge[T Named](sets ...Set[T]) (Set[T], error) {
	b := NewSetBuilder[T](nil)
	for _, s := range sets {
		if s == nil {
			continue
		}
		for _, item := range s.All() {
			if err := b.Add(item); err != nil {
				return nil, err
			}
		}
	}
	return b.Build(), nil
}

// SetBuilder accumulates named items into a Set: the write side. Add refuses
// duplicate names and anything the optional validate hook refuses.
type SetBuilder[T Named] struct {
	validate func(T) error
	items    map[string]T
}

// NewSetBuilder returns an empty builder; validate may be nil.
func NewSetBuilder[T Named](validate func(T) error) *SetBuilder[T] {
	return &SetBuilder[T]{validate: validate, items: map[string]T{}}
}

// Add adds one item.
func (b *SetBuilder[T]) Add(item T) error {
	name := item.GetName()
	if name == "" {
		return fmt.Errorf("an item needs a name")
	}
	if _, dup := b.items[name]; dup {
		return fmt.Errorf("an item with name %s has already been added", name)
	}
	if b.validate != nil {
		if err := b.validate(item); err != nil {
			return err
		}
	}
	b.items[name] = item
	return nil
}

// Build returns the accumulated items as a read-only Set.
func (b *SetBuilder[T]) Build() Set[T] {
	return set[T](b.items)
}
