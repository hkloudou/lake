package lake

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// Event contract under test: emitEvent fires before any early return,
// including a failed Redis call (the index Redis is unreachable). Without
// this guarantee, EventHandlers cannot reliably observe every API call
// attempt, which breaks audit / metrics / tracing use cases.

type spyHandler struct {
	mu     sync.Mutex
	events []string
}

func (s *spyHandler) handler() EventHandler {
	return func(catalog, event string, attrs map[string]any) {
		s.mu.Lock()
		s.events = append(s.events, event)
		s.mu.Unlock()
	}
}

func (s *spyHandler) seen(event string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.events {
		if e == event {
			return true
		}
	}
	return false
}

func newClientWithSpy(t *testing.T) (*Client, *spyHandler) {
	t.Helper()
	// Unreachable Redis → operations fail past the event emit → exercises the
	// "emit before early return" contract for every API.
	c := newDeadClient(t)
	spy := &spyHandler{}
	c.Use(spy.handler())
	return c, spy
}

func TestEmit_ListFiresWhenRedisFails(t *testing.T) {
	c, spy := newClientWithSpy(t)

	res := c.List(context.Background(), "users")
	if res.Err == nil {
		t.Fatalf("expected the Redis error, got nil")
	}
	if !spy.seen("List") {
		t.Fatal("List event must be emitted even when the Redis read fails")
	}
}

func TestEmit_BatchListFiresWhenRedisFails(t *testing.T) {
	c, spy := newClientWithSpy(t)

	c.BatchList(context.Background(), []string{"a", "b"})
	if !spy.seen("BatchList") {
		t.Fatal("BatchList event must be emitted even when the Redis read fails")
	}
}

func TestEmit_SampleFiresWhenTheListingFails(t *testing.T) {
	c, spy := newClientWithSpy(t)

	// The index Redis is unreachable, so the listing fails and the loader
	// never runs; emit must still fire.
	sampler := NewSampler("report", oneCatalog,
		func(context.Context, string, []*ListResult) (map[string]any, error) { return nil, nil })
	_, err := sampler.Sample(context.Background(), c, "users")
	if err == nil {
		t.Fatal("expected the listing error to propagate, got nil")
	}
	if !spy.seen("Sample") {
		t.Fatal("Sample event must be emitted even when the listing fails")
	}
}

var errIntentional = errors.New("intentional")
