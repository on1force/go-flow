package flow

// DerivedStore is a read-only store whose state is a mapped projection of
// a parent store. It updates automatically when the parent updates, and
// should be closed with Close when it's no longer needed — otherwise it
// stays subscribed to the parent for the parent's entire lifetime, even
// if nothing else references the derived store anymore.
type DerivedStore[T any] interface {
	ReadOnlyStore[T]

	// Close detaches the derived store from its parent. After Close, the
	// derived store stops receiving updates and can be garbage collected
	// independently of the parent.
	Close()
}

type derivedStore[T any] struct {
	Store[T]
	unsubscribeParent Unsubscribe
}

func (d *derivedStore[T]) Close() {
	d.unsubscribeParent()
}

// Derived creates a new DerivedStore whose state is a mapped projection
// of a parent ReadOnlyStore. It updates automatically when the parent
// updates. Call Close on the returned store when it's no longer needed to
// detach it from the parent — otherwise the subscription (and the
// derived store's own state) lives for as long as the parent does.
func Derived[Parent any, Child any](parent ReadOnlyStore[Parent], mapper func(Parent) Child) DerivedStore[Child] {
	initialState := mapper(parent.Get())

	childStore := New(initialState)

	// Subscribe to parent changes. The initial fire from Subscribe delivers
	// the current parent value, which maps to the same initialState already
	// held by childStore. The default EqualFunc dedup will detect the
	// no-change and skip the spurious notification — eliminating the
	// double-fire without any special Subscribe variant.
	unsub := parent.Subscribe(func(parentState Parent) {
		childStore.Set(mapper(parentState))
	})

	return &derivedStore[Child]{
		Store:             childStore,
		unsubscribeParent: unsub,
	}
}
