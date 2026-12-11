package csync

import (
	"encoding/json"
	"iter"
	"maps"
	"sync"
)

// Map is a concurrent map implementation that provides thread-safe access.
type Map[K comparable, V any] struct {
	inner map[K]V
	mu    *mapMutex
}

// NewMap creates a new thread-safe map with the specified key and value types.
func NewMap[K comparable, V any]() *Map[K, V] {
	return &Map[K, V]{
		inner: make(map[K]V),
		mu:    &mapMutex{},
	}
}

// NewMapFrom creates a new thread-safe map from an existing map.
func NewMapFrom[K comparable, V any](m map[K]V) *Map[K, V] {
	return &Map[K, V]{
		inner: m,
		mu:    &mapMutex{},
	}
}

// NewLazyMap creates a new lazy-loaded map. The provided load function is
// executed in a separate goroutine to populate the map.
func NewLazyMap[K comparable, V any](load func() map[K]V) *Map[K, V] {
	m := &Map[K, V]{mu: &mapMutex{}}
	m.lock().Lock()
	go func() {
		defer m.lock().Unlock()
		m.inner = load()
	}()
	return m
}

// lock returns the map's mutex, creating it on first use. This keeps
// the zero Map and bare literals such as &Map[string, any]{} (used by the
// package-scope interface assertions and by UnmarshalJSON targets before
// their first decode) safe now that the lock lives behind a pointer. The
// lazy init is unsynchronized, so it is only safe before concurrent use,
// which matches how a zero Map was used before.
func (m *Map[K, V]) lock() *mapMutex {
	if m.mu == nil {
		m.mu = &mapMutex{}
	}
	return m.mu
}

// Reset replaces the inner map with the new one.
func (m *Map[K, V]) Reset(input map[K]V) {
	m.lock().Lock()
	defer m.lock().Unlock()
	m.inner = input
}

// Set sets the value for the specified key in the map.
func (m *Map[K, V]) Set(key K, value V) {
	m.lock().Lock()
	defer m.lock().Unlock()
	m.inner[key] = value
}

// Swap sets the value for the specified key and returns the value it
// replaced, if any, in one atomic step.
func (m *Map[K, V]) Swap(key K, value V) (previous V, loaded bool) {
	m.lock().Lock()
	defer m.lock().Unlock()
	previous, loaded = m.inner[key]
	m.inner[key] = value
	return previous, loaded
}

// Del deletes the specified key from the map.
func (m *Map[K, V]) Del(key K) {
	m.lock().Lock()
	defer m.lock().Unlock()
	delete(m.inner, key)
}

// CompareAndDelete deletes the key only if the current value matches the
// expected pointer. Returns true if the deletion occurred. This is the
// ABA-safe cleanup primitive: it prevents a deferred cleanup from removing
// a value that was replaced by a newer writer in the window between the
// explicit Del and the deferred Del.
func (m *Map[K, V]) CompareAndDelete(key K, expected any) bool {
	m.lock().Lock()
	defer m.lock().Unlock()
	current, ok := m.inner[key]
	if !ok {
		return false
	}
	if any(current) != expected {
		return false
	}
	delete(m.inner, key)
	return true
}

// Get gets the value for the specified key from the map.
func (m *Map[K, V]) Get(key K) (V, bool) {
	m.lock().RLock()
	defer m.lock().RUnlock()
	v, ok := m.inner[key]
	return v, ok
}

// Len returns the number of items in the map.
func (m *Map[K, V]) Len() int {
	m.lock().RLock()
	defer m.lock().RUnlock()
	return len(m.inner)
}

// GetOrSet gets and returns the key if it exists, otherwise, it executes the
// given function, set its return value for the given key, and returns it.
func (m *Map[K, V]) GetOrSet(key K, fn func() V) V {
	got, ok := m.Get(key)
	if ok {
		return got
	}
	value := fn()
	m.Set(key, value)
	return value
}

// Take gets an item and then deletes it.
func (m *Map[K, V]) Take(key K) (V, bool) {
	m.lock().Lock()
	defer m.lock().Unlock()
	v, ok := m.inner[key]
	delete(m.inner, key)
	return v, ok
}

// Copy returns a copy of the inner map.
func (m *Map[K, V]) Copy() map[K]V {
	m.lock().RLock()
	defer m.lock().RUnlock()
	return maps.Clone(m.inner)
}

// Seq2 returns an iter.Seq2 that yields key-value pairs from the map.
func (m *Map[K, V]) Seq2() iter.Seq2[K, V] {
	dst := m.Copy()
	return func(yield func(K, V) bool) {
		for k, v := range dst {
			if !yield(k, v) {
				return
			}
		}
	}
}

// Seq returns an iter.Seq that yields values from the map.
func (m *Map[K, V]) Seq() iter.Seq[V] {
	return func(yield func(V) bool) {
		for _, v := range m.Seq2() {
			if !yield(v) {
				return
			}
		}
	}
}

var (
	_ json.Unmarshaler = &Map[string, any]{}
	_ json.Marshaler   = &Map[string, any]{}
)

// mapMutex is the shared lock behind a Map. It lives behind a pointer so
// Map's value type (required by the invopop/jsonschema JSONSchemaAlias
// protocol) stays lock-free and safe to copy.
type mapMutex struct {
	mu sync.RWMutex
}

// JSONSchemaAlias returns the plain map type the reflector reflects.
func (Map[K, V]) JSONSchemaAlias() any {
	m := map[K]V{}
	return m
}

// UnmarshalJSON implements json.Unmarshaler.
func (m *Map[K, V]) UnmarshalJSON(data []byte) error {
	m.lock().Lock()
	defer m.lock().Unlock()
	m.inner = make(map[K]V)
	return json.Unmarshal(data, &m.inner)
}

// MarshalJSON implements json.Marshaler.
func (m *Map[K, V]) MarshalJSON() ([]byte, error) {
	m.lock().RLock()
	defer m.lock().RUnlock()
	return json.Marshal(m.inner)
}

// Lock acquires the map's write lock. It forwards to the shared mutex so
// the rest of the package keeps calling m.lock().Lock as before.
func (mm *mapMutex) Lock() { mm.mu.Lock() }

// Unlock releases the map's write lock.
func (mm *mapMutex) Unlock() { mm.mu.Unlock() }

// RLock acquires the map's read lock.
func (mm *mapMutex) RLock() { mm.mu.RLock() }

// RUnlock releases the map's read lock.
func (mm *mapMutex) RUnlock() { mm.mu.RUnlock() }
