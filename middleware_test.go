package lake

import (
	"context"
	"sync"
	"testing"
)

// 被测的事件约定：emitEvent 在任何提前返回之前触发，包括 Redis 调用失败的
// 情况（索引 Redis 不可达）。没有这个保证，EventHandler 就无法可靠地观察到
// 每一次 API 调用尝试，审计 / 指标 / 链路追踪这些用途就会失效。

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
	// Redis 不可达 → 操作在事件发出之后才失败 → 对每个 API 检验“先发出事件，
	// 再提前返回”的约定。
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

	// 索引 Redis 不可达，所以列出失败，loader 也不会运行；事件仍必须发出。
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
