package xsync

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// SingleFlight dedupes concurrent calls under the same key — only one
// invocation of fn runs at a time per key; waiters share its result.
//
// Every caller is bound by its own context only. A waiter whose context ends
// stops waiting; and a waiter does not inherit the leader's cancellation: if
// the shared run ended with a context error while the waiter's own context is
// still live, the waiter runs fn itself.
//
// If fn does not complete normally (it panics, or exits via runtime.Goexit),
// the abnormal exit keeps propagating in the leader caller and waiters
// receive an explicit error. The zero value is ready to use.
type SingleFlight[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

type call[T any] struct {
	done chan struct{} // closed once val and err are set
	val  T
	err  error
}

func (g *SingleFlight[T]) Do(ctx context.Context, key string, fn func() (T, error)) (T, error) {
	c := &call[T]{done: make(chan struct{})}
	for {
		g.mu.Lock()
		running, ok := g.calls[key]
		if !ok {
			if g.calls == nil {
				g.calls = map[string]*call[T]{}
			}
			g.calls[key] = c
			g.mu.Unlock()
			break
		}
		g.mu.Unlock()
		select {
		case <-running.done:
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		}
		if ctx.Err() == nil && (errors.Is(running.err, context.Canceled) || errors.Is(running.err, context.DeadlineExceeded)) {
			continue // the leader's context ended, not this caller's
		}
		return running.val, running.err
	}

	// Cleanup must run even if fn never returns (panic, or runtime.Goexit —
	// e.g. a t.Fatalf inside a loader): otherwise the key stays in the map
	// and every future waiter blocks forever. In both abnormal cases waiters
	// get an explicit error — NOT (zero, nil), which would be
	// indistinguishable from a successful call that produced the zero value
	// (e.g. an empty cache entry). The completed flag, not recover(), detects
	// this: recover() cannot see a Goexit, and not recovering lets the panic
	// keep propagating in this (leader) caller unaltered.
	completed := false
	defer func() {
		if !completed {
			c.err = fmt.Errorf("xsync: singleflight leader did not complete (panic or runtime.Goexit)")
		}
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()

	c.val, c.err = fn()
	completed = true
	return c.val, c.err
}
