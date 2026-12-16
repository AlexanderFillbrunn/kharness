package common

import "fmt"

// Named is a feature item with a name: a tool, skill or task kind.
type Named interface {
	GetName() string
}

// Set is a read-only collection of named feature items: the kinds a source
// holds, offered and looked up by name.
type Set[T Named] interface {
	// All returns every item, in a fixed order, so that two requests built
	// from the same set carry the same items in the same order.
	All() []T
	// Get returns one item by name.
	Get(name string) (T, bool)
}

// NewSet presents a plain slice as a Set.
func NewSet[T Named](items []T) Set[T] { return setSlice[T](items) }

type setSlice[T Named] []T

func (s setSlice[T]) All() []T { return s }

func (s setSlice[T]) Get(name string) (T, bool) {
	for _, item := range s {
		if item.GetName() == name {
			return item, true
		}
	}
	var zero T
	return zero, false
}

// SetBuilder accumulates named items into a Set: the write side. Register
// refuses duplicate names and anything the optional validate hook refuses.
type SetBuilder[T Named] struct {
	validate func(T) error
	items    []T
	seen     map[string]bool
}

// NewSetBuilder returns an empty builder; validate may be nil.
func NewSetBuilder[T Named](validate func(T) error) *SetBuilder[T] {
	return &SetBuilder[T]{validate: validate, seen: map[string]bool{}}
}

// Register adds one item.
func (b *SetBuilder[T]) Register(item T) error {
	name := item.GetName()
	if name == "" {
		return fmt.Errorf("an item needs a name")
	}
	if b.seen[name] {
		return fmt.Errorf("an item with name %s has already been registered", name)
	}
	if b.validate != nil {
		if err := b.validate(item); err != nil {
			return err
		}
	}
	b.seen[name] = true
	b.items = append(b.items, item)
	return nil
}

// Build returns the accumulated items as a read-only Set.
func (b *SetBuilder[T]) Build() Set[T] {
	return NewSet(b.items)
}
