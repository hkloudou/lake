package xsync

import (
	"context"
	"fmt"
	"sync"
)

// SingleFlight dedupes concurrent calls under the same key — only one
// invocation of fn runs at a time per key; waiters share its result.
//
// Every caller is bound by its own context only. A waiter whose context ends
// stops waiting; and a waiter does not inherit the leader's cancellation: if
// the shared run failed when the leader's context had ended, a waiter whose
// own context is still live runs fn itself.
//
// Whether the leader had given up is asked of its context, not read from the
// error. A context cancelled with a cause of its own (context.WithCancelCause)
// comes out of net/http as that cause, which is no context error, and would
// pass for a failure of the work itself. Running fn once more is what every
// use here can afford: fn fetches, or computes from what was fetched, and
// doing that twice leaves what once would have.
//
// If fn does not complete normally (it panics, or exits via runtime.Goexit),
// the abnormal exit keeps propagating in the leader caller and waiters
// receive an explicit error. The zero value is ready to use.
type SingleFlight[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

type call[T any] struct {
	done chan struct{} // closed once val, err and left are set
	val  T
	err  error
	left bool // the leader's context had ended when fn returned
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
		if running.err != nil && running.left && ctx.Err() == nil {
			continue // the leader gave up, not this caller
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
	c.left = ctx.Err() != nil
	completed = true
	return c.val, c.err
}
