# Flow

Reactive state stores for Go — the ergonomics of Zustand/Svelte stores, built on the standard library.

- **Zero dependencies**
- **Generics-first** — no `interface{}`, no casting
- **Deadlock-proof** — subscribers are notified outside the lock, so calling `Set`/`Get` from within a callback is safe
- **Panic-safe** — a panicking subscriber or middleware can't crash the writer or the process

## Install

```bash
go get github.com/on1force/go-flow
```

## Usage

```go
store := flow.New(0)

unsub := store.Subscribe(func(state int) {
    fmt.Println("state is now:", state)
})
defer unsub()

store.Set(5)
store.Update(func(current int) int { return current * 2 })
```

By default, `Set`/`Update` skip notifying subscribers when the new value equals the old one (checked with `reflect.DeepEqual`). Disable this with `flow.WithEqualFunc[int](nil)`, or supply your own comparator for cheaper/custom equality.

## Derived stores

A read-only projection that stays in sync with a parent store.

```go
parent := flow.New(10)

isLarge := flow.Derived(parent, func(p int) bool { return p > 50 })
isLarge.Subscribe(func(v bool) { fmt.Println("large?", v) })

parent.Set(100) // isLarge's subscribers fire with true

isLarge.Close() // detach from parent when done — otherwise it stays
                 // subscribed for the parent's entire lifetime
```

## Middleware

```go
store := flow.New("initial", flow.WithMiddleware(middleware.Logger[string]()))
store.Set("updated")
```

## Async broadcast

By default, `Set`/`Update` notify subscribers sequentially on the calling goroutine. For UI-style listeners, fire each one in its own goroutine instead:

```go
store := flow.New(0, flow.WithAsyncBroadcast[int]())
```

## Notes on concurrency

- Deadlock-proof means what it says: a subscriber can safely call `Set`, `Get`, or `Subscribe` on the same store. It does **not** mean cross-writer ordering is guaranteed — under concurrent `Set`/`Update` calls from multiple goroutines, subscriber notifications can interleave. If your use case needs strict ordering, embed a sequence number in your state and have subscribers discard stale values.
- `WithAsyncBroadcast` spawns one goroutine per subscriber per update, unbounded. Fine for a handful of listeners; use your own fan-out/worker pool if you have many.

## License

MIT
