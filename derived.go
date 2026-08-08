package flow

// Derived creates a new ReadOnlyStore whose state is a mapped projection
// of a parent ReadOnlyStore. It updates automatically when the parent updates.
func Derived[Parent any, Child any](parent ReadOnlyStore[Parent], mapper func(Parent) Child) ReadOnlyStore[Child] {
	initialState := mapper(parent.Get())

	childStore := New(initialState)

	// Subscribe to parent changes. The initial fire from Subscribe delivers
	// the current parent value, which maps to the same initialState already
	// held by childStore. The default EqualFunc dedup will detect the
	// no-change and skip the spurious notification — eliminating the
	// double-fire without any special Subscribe variant.
	parent.Subscribe(func(parentState Parent) {
		childStore.Set(mapper(parentState))
	})

	return childStore
}
