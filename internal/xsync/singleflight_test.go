package xsync

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestSingleFlight_PanicDoesNotWedgeKey is the regression guard: a fn that
// panics must still free its key (via the deferred cleanup), so a later Do with
// the same key runs fresh instead of blocking forever on the WaitGroup.
func TestSingleFlight_PanicDoesNotWedgeKey(t *testing.T) {
	g := new(SingleFlight[int])

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic must propagate to the leader caller")
			}
		}()
		_, _ = g.Do(context.Background(), "k", func() (int, error) { panic("boom") })
	}()

	// If the key were still held, this Do would deadlock on wg.Wait().
	got, err := g.Do(context.Background(), "k", func() (int, error) { return 42, nil })
	if err != nil || got != 42 {
		t.Fatalf("after a panicking call, Do(k) = (%d, %v), want (42, nil)", got, err)
	}
}

// testAbnormalLeaderSurfacesErrorToWaiters: a waiter joined to a leader whose
// fn never returns (panic or runtime.Goexit) must observe an ERROR — not
// (zero, nil), which would be indistinguishable from a successful call that
// produced the zero value (an empty cache entry, a zero sample). The abnormal
// exit itself still belongs to the leader only.
//
// The waiter's registration cannot be observed from outside, so the test
// retries the interleaving with a fresh key until the waiter actually joins
// the in-flight call (detected via its fallback fn NOT running) — a lost race
// retries instead of flaking on a starved CI runner.
func testAbnormalLeaderSurfacesErrorToWaiters(t *testing.T, abort func()) {
	t.Helper()
	g := new(SingleFlight[int])

	for attempt := 0; attempt < 100; attempt++ {
		key := fmt.Sprintf("k%d", attempt)
		entered := make(chan struct{})
		release := make(chan struct{})
		go func() { // leader: exits abnormally once released
			defer func() { _ = recover() }()
			_, _ = g.Do(context.Background(), key, func() (int, error) {
				close(entered)
				<-release
				abort()
				return 0, nil // unreachable
			})
		}()
		<-entered

		type result struct {
			v     int
			err   error
			ownFn bool
		}
		done := make(chan result, 1)
		go func() { // waiter: tries to join the in-flight call
			own := false
			v, err := g.Do(context.Background(), key, func() (int, error) {
				own = true // lost the race: the leader was already gone
				return -1, nil
			})
			done <- result{v, err, own}
		}()
		time.Sleep(10 * time.Millisecond) // best-effort; a missed join just retries
		close(release)

		res := <-done
		if res.ownFn {
			continue // waiter never joined this flight; retry with a fresh key
		}
		if res.err == nil || !strings.Contains(res.err.Error(), "did not complete") {
			t.Fatalf("waiter got (%d, %v), want a leader-did-not-complete error", res.v, res.err)
		}
		return
	}
	t.Fatal("waiter never joined the leader's flight in 100 attempts")
}

func TestSingleFlight_PanicSurfacesErrorToWaiters(t *testing.T) {
	testAbnormalLeaderSurfacesErrorToWaiters(t, func() { panic("boom") })
}

// runtime.Goexit is the t.Fatalf path: a loader calling t.Fatalf inside a
// test must not hand concurrent waiters a phantom (zero, nil) success.
func TestSingleFlight_GoexitSurfacesErrorToWaiters(t *testing.T) {
	testAbnormalLeaderSurfacesErrorToWaiters(t, runtime.Goexit)
}

// TestSingleFlight_ReturnsValueAndError covers the plain passthrough: Do returns
// fn's value and error unchanged.
func TestSingleFlight_ReturnsValueAndError(t *testing.T) {
	g := new(SingleFlight[string])

	if v, err := g.Do(context.Background(), "a", func() (string, error) { return "ok", nil }); v != "ok" || err != nil {
		t.Fatalf(`Do("a") = (%q, %v), want ("ok", nil)`, v, err)
	}

	sentinel := errors.New("boom")
	if v, err := g.Do(context.Background(), "b", func() (string, error) { return "", sentinel }); v != "" || !errors.Is(err, sentinel) {
		t.Fatalf(`Do("b") = (%q, %v), want ("", boom)`, v, err)
	}
}

// TestSingleFlight_WaiterDoesNotInheritLeadersCancellation: the shared run
// uses the leader's context. When that context ends, a waiter whose own
// context is live must not be handed the leader's error: it runs fn itself.
//
// That the leader's context ended is told by the context, not by the words
// of the error. A context may be cancelled with a reason of its own
// (context.WithCancelCause), and net/http reports a request cancelled that
// way with that reason: an error that is neither context.Canceled nor
// context.DeadlineExceeded. The join is retried like in
// testAbnormalLeaderSurfacesErrorToWaiters.
func TestSingleFlight_WaiterDoesNotInheritLeadersCancellation(t *testing.T) {
	for name, reason := range map[string]error{
		"a plain cancellation":             nil,
		"a cancellation with its own word": errors.New("the leader's client went away"),
	} {
		t.Run(name, func(t *testing.T) {
			g := new(SingleFlight[int])
			for attempt := 0; attempt < 100; attempt++ {
				key := fmt.Sprintf("k%d", attempt)
				leaderCtx, cancel := context.WithCancelCause(context.Background())
				entered := make(chan struct{})
				go func() {
					_, _ = g.Do(leaderCtx, key, func() (int, error) {
						close(entered)
						<-leaderCtx.Done()
						return 0, context.Cause(leaderCtx)
					})
				}()
				<-entered

				type result struct {
					v      int
					err    error
					joined bool
				}
				done := make(chan result, 1)
				go func() {
					joined := false
					v, err := g.Do(context.Background(), key, func() (int, error) {
						// Runs after the leader is gone. If the leader had already
						// been cancelled, this caller waited for it first.
						joined = leaderCtx.Err() != nil
						return 42, nil
					})
					done <- result{v, err, joined}
				}()
				time.Sleep(10 * time.Millisecond) // best-effort; a missed join just retries
				cancel(reason)

				res := <-done
				if res.v != 42 || res.err != nil {
					t.Fatalf("waiter got (%d, %v), want (42, nil): the leader's cancellation is not the waiter's", res.v, res.err)
				}
				if res.joined {
					return
				}
			}
			t.Fatal("waiter never joined the leader's flight in 100 attempts")
		})
	}
}

// TestSingleFlight_WaiterStopsAtItsOwnDeadline: a waiter is bound by its own
// context, not by how long the leader takes.
func TestSingleFlight_WaiterStopsAtItsOwnDeadline(t *testing.T) {
	g := new(SingleFlight[int])
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	go func() {
		_, _ = g.Do(context.Background(), "k", func() (int, error) {
			close(entered)
			<-release
			return 1, nil
		})
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := g.Do(ctx, "k", func() (int, error) { return 2, nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter err = %v, want its own deadline", err)
	}
}
