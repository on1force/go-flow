// Package flow provides a generic, zero-dependency, and deadlock-proof
// reactive state management library for Go. It allows you to create stores,
// subscribe to state changes, and safely manage concurrent state transitions.
package flow

import (
	"reflect"
	"sync"
	"sync/atomic"
)

// Listener is the callback triggered on state changes.
type Listener[T any] func(state T)

// Unsubscribe removes a listener.
type Unsubscribe func()

// ReadOnlyStore is a restricted interface for state management.
type ReadOnlyStore[T any] interface {
	Get() T
	Subscribe(listener Listener[T]) Unsubscribe
}

// Store is the primary interface for state management.
type Store[T any] interface {
	ReadOnlyStore[T]
	Set(val T)
	Update(fn func(current T) T)
}

// listenerEntry is an internal struct to track listeners with a unique ID.
type listenerEntry[T any] struct {
	id int64
	cb Listener[T]
}

type flowStore[T any] struct {
	mu      sync.RWMutex
	value   T
	subs    []listenerEntry[T]
	nextID  atomic.Int64
	options Options[T]
}

// New creates a new Store with the given initial state.
// By default, Set/Update skip subscriber notification when the new value
// equals the old value (using reflect.DeepEqual). Disable with
// WithEqualFunc[int](nil) or supply a custom comparator.
func New[T any](initialState T, opts ...Option[T]) Store[T] {
	options := Options[T]{
		EqualFunc: valuesEqual[T],
	}
	for _, opt := range opts {
		opt(&options)
	}

	return &flowStore[T]{
		value:   initialState,
		subs:    make([]listenerEntry[T], 0),
		options: options,
	}
}

func (f *flowStore[T]) Get() T {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.value
}

func (f *flowStore[T]) Set(val T) {
	f.mu.Lock()
	oldVal := f.value
	f.value = val

	// No-op if value unchanged and dedup enabled (default for comparable types)
	if f.options.EqualFunc != nil && f.options.EqualFunc(oldVal, val) {
		f.mu.Unlock()
		return
	}

	callbacks := f.copyCallbacks()
	f.mu.Unlock()

	f.notify(oldVal, val, callbacks)
}

func (f *flowStore[T]) Update(fn func(current T) T) {
	f.mu.Lock()
	oldVal := f.value
	newVal := fn(f.value)
	f.value = newVal

	if f.options.EqualFunc != nil && f.options.EqualFunc(oldVal, newVal) {
		f.mu.Unlock()
		return
	}

	callbacks := f.copyCallbacks()
	f.mu.Unlock()

	f.notify(oldVal, newVal, callbacks)
}

func (f *flowStore[T]) Subscribe(listener Listener[T]) Unsubscribe {
	f.mu.Lock()

	id := f.nextID.Add(1)
	f.subs = append(f.subs, listenerEntry[T]{id: id, cb: listener})
	currentVal := f.value
	async := f.options.AsyncBroadcast

	f.mu.Unlock()

	// Fire initial value — respects AsyncBroadcast setting
	if async {
		go safeCall(func() { listener(currentVal) })
	} else {
		safeCall(func() { listener(currentVal) })
	}

	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()

		for i, entry := range f.subs {
			if entry.id == id {
				f.subs = append(f.subs[:i], f.subs[i+1:]...)
				break
			}
		}
	}
}

// copyCallbacks snapshots the current subscriber callbacks while the write lock is held.
func (f *flowStore[T]) copyCallbacks() []Listener[T] {
	callbacks := make([]Listener[T], len(f.subs))
	for i, entry := range f.subs {
		callbacks[i] = entry.cb
	}
	return callbacks
}

// notify fires middlewares then dispatches to subscribers.
// Lock MUST NOT be held when calling this.
func (f *flowStore[T]) notify(oldVal, newVal T, callbacks []Listener[T]) {
	for _, mw := range f.options.Middlewares {
		mw := mw
		safeCall(func() { mw(oldVal, newVal) })
	}

	if f.options.AsyncBroadcast {
		for _, cb := range callbacks {
			cb := cb
			go safeCall(func() { cb(newVal) })
		}
	} else {
		for _, cb := range callbacks {
			cb := cb
			safeCall(func() { cb(newVal) })
		}
	}
}

// safeCall isolates a single callback invocation so that a panicking
// subscriber or middleware can't crash the caller of Set/Update (sync
// mode) or the whole process (async mode, where an unrecovered goroutine
// panic is otherwise fatal).
func safeCall(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}

// valuesEqual uses reflect.DeepEqual as a default equality check
// when no custom EqualFunc is provided. This avoids spurious
// notifications on Set(sameValue).
func valuesEqual[T any](a, b T) bool {
	return reflect.DeepEqual(a, b)
}
