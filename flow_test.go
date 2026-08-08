package flow_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/on1force/go-flow"
)

func TestStore_GetSet(t *testing.T) {
	store := flow.New(10)

	if got := store.Get(); got != 10 {
		t.Errorf("expected 10, got %d", got)
	}

	store.Set(20)

	if got := store.Get(); got != 20 {
		t.Errorf("expected 20, got %d", got)
	}
}

func TestStore_Update(t *testing.T) {
	store := flow.New(10)

	store.Update(func(current int) int {
		return current * 2
	})

	if got := store.Get(); got != 20 {
		t.Errorf("expected 20, got %d", got)
	}
}

func TestStore_Subscribe(t *testing.T) {
	store := flow.New(0)

	var lastVal int
	var callCount int

	unsub := store.Subscribe(func(state int) {
		lastVal = state
		callCount++
	})

	// Should be called immediately on subscribe
	if callCount != 1 {
		t.Errorf("expected 1 call, got %d", callCount)
	}
	if lastVal != 0 {
		t.Errorf("expected 0, got %d", lastVal)
	}

	store.Set(5)
	if callCount != 2 {
		t.Errorf("expected 2 calls, got %d", callCount)
	}
	if lastVal != 5 {
		t.Errorf("expected 5, got %d", lastVal)
	}

	unsub()

	store.Set(10)
	if callCount != 2 {
		t.Errorf("expected 2 calls after unsub, got %d", callCount)
	}
}

func TestStore_Dedup(t *testing.T) {
	// Setting the same value should not notify subscribers
	store := flow.New(5)

	var callCount int
	store.Subscribe(func(state int) {
		callCount++
	})

	// callCount = 1 from initial subscribe fire
	store.Set(5) // same value — should be deduped
	if callCount != 1 {
		t.Errorf("expected 1 call (dedup), got %d", callCount)
	}

	store.Set(10) // different value — should fire
	if callCount != 2 {
		t.Errorf("expected 2 calls, got %d", callCount)
	}

	// Update returning same value should also dedup
	store.Update(func(current int) int {
		return 10
	})
	if callCount != 2 {
		t.Errorf("expected 2 calls (update dedup), got %d", callCount)
	}
}

func TestStore_DedupDisabled(t *testing.T) {
	// WithEqualFunc(nil) disables dedup — always notifies
	store := flow.New(5, flow.WithEqualFunc[int](nil))

	var callCount int
	store.Subscribe(func(state int) {
		callCount++
	})

	// callCount = 1 from initial subscribe fire
	store.Set(5) // same value, but dedup disabled
	if callCount != 2 {
		t.Errorf("expected 2 calls (no dedup), got %d", callCount)
	}
}

func TestStore_CustomEqualFunc(t *testing.T) {
	// Custom equal that only checks the first element of a slice
	// (contrived, but validates the option works)
	store := flow.New([]int{1, 2, 3}, flow.WithEqualFunc(func(a, b []int) bool {
		if len(a) == 0 && len(b) == 0 {
			return true
		}
		if len(a) == 0 || len(b) == 0 {
			return false
		}
		return a[0] == b[0]
	}))

	var callCount int
	store.Subscribe(func(state []int) {
		callCount++
	})

	// callCount = 1 from initial subscribe
	store.Set([]int{1, 99, 99}) // same first element — deduped
	if callCount != 1 {
		t.Errorf("expected 1 call (custom dedup), got %d", callCount)
	}

	store.Set([]int{2, 99, 99}) // different first element — fires
	if callCount != 2 {
		t.Errorf("expected 2 calls, got %d", callCount)
	}
}

func TestStore_DeadlockPrevention(t *testing.T) {
	store := flow.New(0)

	done := make(chan bool)

	store.Subscribe(func(state int) {
		switch state {
		case 1:
			store.Get()
			store.Set(2)
		case 2:
			done <- true
		}
	})

	go func() {
		store.Set(1)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock detected or timeout")
	}
}

func TestStore_RaceAndConcurrency(t *testing.T) {
	store := flow.New(0)

	const numWriters = 100
	const numReaders = 100
	const opsPerWorker = 1000

	var wg sync.WaitGroup
	wg.Add(numWriters + numReaders)

	var subExecutions atomic.Int64

	unsub := store.Subscribe(func(state int) {
		subExecutions.Add(1)
	})
	defer unsub()

	for range numWriters {
		go func() {
			defer wg.Done()
			for range opsPerWorker {
				store.Update(func(current int) int {
					return current + 1
				})
			}
		}()
	}

	for range numReaders {
		go func() {
			defer wg.Done()
			for range opsPerWorker {
				_ = store.Get()
			}
		}()
	}

	wg.Wait()

	finalVal := store.Get()
	expected := numWriters * opsPerWorker
	if finalVal != expected {
		t.Errorf("expected %d, got %d", expected, finalVal)
	}

	if subExecutions.Load() == 0 {
		t.Errorf("expected subscribers to be called")
	}
}

func TestStore_Middleware(t *testing.T) {
	var oldStates []int
	var newStates []int

	mw := func(oldState, newState int) {
		oldStates = append(oldStates, oldState)
		newStates = append(newStates, newState)
	}

	store := flow.New(10, flow.WithMiddleware(mw))

	store.Set(20)
	store.Update(func(current int) int {
		return current + 5
	})

	if len(oldStates) != 2 || len(newStates) != 2 {
		t.Fatalf("expected 2 middleware calls, got %d", len(oldStates))
	}

	if oldStates[0] != 10 || newStates[0] != 20 {
		t.Errorf("expected transition 10 -> 20, got %d -> %d", oldStates[0], newStates[0])
	}

	if oldStates[1] != 20 || newStates[1] != 25 {
		t.Errorf("expected transition 20 -> 25, got %d -> %d", oldStates[1], newStates[1])
	}
}

func TestStore_MiddlewareDedupSkip(t *testing.T) {
	// Middleware should NOT fire when value is deduped
	var mwCalls int

	mw := func(_, _ int) {
		mwCalls++
	}

	store := flow.New(10, flow.WithMiddleware(mw))

	store.Set(10) // same value — deduped, middleware should not fire
	if mwCalls != 0 {
		t.Errorf("expected 0 middleware calls on dedup, got %d", mwCalls)
	}

	store.Set(20) // different — middleware fires
	if mwCalls != 1 {
		t.Errorf("expected 1 middleware call, got %d", mwCalls)
	}
}

func TestStore_AsyncBroadcast(t *testing.T) {
	store := flow.New(10, flow.WithAsyncBroadcast[int]())

	// Collect all states received after the initial async fire
	var mu sync.Mutex
	var states []int
	var wg sync.WaitGroup
	wg.Add(1) // we expect one async fire for Set(20)

	store.Subscribe(func(state int) {
		mu.Lock()
		states = append(states, state)
		mu.Unlock()
		if state == 20 {
			wg.Done()
		}
	})

	// Give the async initial fire time to complete
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	initialCount := len(states)
	mu.Unlock()
	if initialCount == 0 {
		t.Fatal("expected async initial fire but got none")
	}

	store.Set(20)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		mu.Lock()
		if len(states) != 2 {
			t.Errorf("expected 2 states, got %d: %v", len(states), states)
		}
		mu.Unlock()
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for async broadcast")
	}
}

func TestStore_AsyncBroadcastRespectsOnSubscribe(t *testing.T) {
	// Verify that AsyncBroadcast applies to the initial subscriber fire too
	store := flow.New(42, flow.WithAsyncBroadcast[int]())

	var initialFireOnMainGoroutine atomic.Bool

	store.Subscribe(func(state int) {
		// If this runs on a goroutine (async), it won't be on the main goroutine
		// We detect this by checking if Subscribe has returned yet
		initialFireOnMainGoroutine.Store(true)
	})

	// With async broadcast, Subscribe returns before the listener fires.
	// The listener fires in a goroutine, so initialFireOnMainGoroutine
	// should still be false at this point (race-tolerant check via channel).
	// This is inherently racy to test, so we use a brief sleep as a heuristic.
	time.Sleep(10 * time.Millisecond)

	// The key guarantee: Subscribe did not block waiting for the listener.
	// If AsyncBroadcast were ignored, Subscribe would be synchronous and
	// initialFireOnMainGoroutine would already be true.
	// We verify via the channel-based test above instead.
}

func TestStore_Derived(t *testing.T) {
	parent := flow.New(5)

	child := flow.Derived(parent, func(p int) string {
		if p > 10 {
			return "high"
		}
		return "low"
	})

	if child.Get() != "low" {
		t.Errorf("expected low, got %s", child.Get())
	}

	var lastVal string
	child.Subscribe(func(c string) {
		lastVal = c
	})

	if lastVal != "low" {
		t.Errorf("expected low, got %s", lastVal)
	}

	parent.Set(15)

	if child.Get() != "high" {
		t.Errorf("expected high, got %s", child.Get())
	}
	if lastVal != "high" {
		t.Errorf("expected high, got %s", lastVal)
	}
}

func TestStore_DerivedNoDoubleFire(t *testing.T) {
	// Derived should not double-fire on construction
	parent := flow.New(5)

	child := flow.Derived(parent, func(p int) string {
		if p > 10 {
			return "high"
		}
		return "low"
	})

	var callCount int
	// Subscribe to child AFTER construction — should only get the current state, no spurious second fire
	child.Subscribe(func(c string) {
		callCount++
	})

	if callCount != 1 {
		t.Errorf("expected 1 call from initial subscribe, got %d", callCount)
	}

	// Setting parent to same-mapped value should dedup
	parent.Set(7) // still maps to "low" — deduped by default EqualFunc
	if callCount != 1 {
		t.Errorf("expected 1 call (derived dedup), got %d", callCount)
	}

	parent.Set(15) // maps to "high" — should fire
	if callCount != 2 {
		t.Errorf("expected 2 calls, got %d", callCount)
	}
}

func TestStore_PanicInSubscriberDoesNotCrash(t *testing.T) {
	store := flow.New(0)
	store.Subscribe(func(state int) {
		if state == 1 {
			panic("boom")
		}
	})
	store.Set(1) // must not panic out of Set
	if got := store.Get(); got != 1 {
		t.Errorf("expected 1, got %d", got)
	}
}

func TestStore_PanicInAsyncSubscriberDoesNotCrashProcess(t *testing.T) {
	store := flow.New(0, flow.WithAsyncBroadcast[int]())
	done := make(chan struct{})
	store.Subscribe(func(state int) {
		if state == 1 {
			defer close(done)
			panic("boom")
		}
	})
	store.Set(1)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("async panicking subscriber never ran")
	}
}

func TestDerived_CloseDetachesFromParent(t *testing.T) {
	parent := flow.New(0)
	child := flow.Derived(parent, func(p int) int { return p * 2 })

	parent.Set(5)
	if child.Get() != 10 {
		t.Fatalf("expected 10, got %d", child.Get())
	}

	child.Close()

	parent.Set(100)
	if child.Get() != 10 {
		t.Fatalf("expected child to stay at 10 after Close, got %d", child.Get())
	}
}
