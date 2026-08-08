package flow

// Middleware intercepts state changes.
type Middleware[T any] func(oldState, newState T)

// EqualFunc determines whether two states are considered equal.
// Subscribers are not notified when the new state equals the old state.
type EqualFunc[T any] func(a, b T) bool

// Options holds the configuration for a Store.
type Options[T any] struct {
	AsyncBroadcast bool
	Middlewares    []Middleware[T]
	EqualFunc      EqualFunc[T]
}

// Option applies a configuration to Options.
type Option[T any] func(*Options[T])

// WithAsyncBroadcast enables asynchronous notification of subscribers.
func WithAsyncBroadcast[T any]() Option[T] {
	return func(o *Options[T]) {
		o.AsyncBroadcast = true
	}
}

// WithMiddleware appends a middleware to the execution pipeline.
func WithMiddleware[T any](mw Middleware[T]) Option[T] {
	return func(o *Options[T]) {
		o.Middlewares = append(o.Middlewares, mw)
	}
}

// WithEqualFunc sets a custom equality function for deduplication.
// When EqualFunc returns true for (old, new), subscribers are not notified.
// Pass nil to disable dedup (every Set/Update fires subscribers unconditionally).
func WithEqualFunc[T any](eq EqualFunc[T]) Option[T] {
	return func(o *Options[T]) {
		o.EqualFunc = eq
	}
}
