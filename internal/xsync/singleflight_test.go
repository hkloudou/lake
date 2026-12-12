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

// TestSingleFlight_PanicDoesNotWedgeKey 是回归防护：发生 panic 的 fn 仍然
// 必须释放它的 key（通过 defer 的清理），这样之后用同一个 key 的 Do 会重新
// 运行，而不是永远阻塞在 WaitGroup 上。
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

	// 如果 key 仍然被占着，这次 Do 会在 wg.Wait() 上死锁。
	got, err := g.Do(context.Background(), "k", func() (int, error) { return 42, nil })
	if err != nil || got != 42 {
		t.Fatalf("after a panicking call, Do(k) = (%d, %v), want (42, nil)", got, err)
	}
}

// testAbnormalLeaderSurfacesErrorToWaiters：等待者加入了一个 fn 永远不返回
// （panic 或 runtime.Goexit）的领头者，它必须看到一个错误——而不是
// (zero, nil)，后者与一次产生了零值的成功调用（一个空的缓存条目、一个为零
// 的派生值）无法区分。异常退出本身仍然只属于领头者。
//
// 等待者的登记无法从外部观察到，所以测试用一个新的 key 重试这种交错，直到
// 等待者真的加入了进行中的调用（通过它的后备 fn 没有运行来判断）——竞争
// 输了就重试，而不是在资源紧张的 CI runner 上时好时坏。
func testAbnormalLeaderSurfacesErrorToWaiters(t *testing.T, abort func()) {
	t.Helper()
	g := new(SingleFlight[int])

	for attempt := 0; attempt < 100; attempt++ {
		key := fmt.Sprintf("k%d", attempt)
		entered := make(chan struct{})
		release := make(chan struct{})
		go func() { // 领头者：一旦放行就异常退出
			defer func() { _ = recover() }()
			_, _ = g.Do(context.Background(), key, func() (int, error) {
				close(entered)
				<-release
				abort()
				return 0, nil // 不可达
			})
		}()
		<-entered

		type result struct {
			v     int
			err   error
			ownFn bool
		}
		done := make(chan result, 1)
		go func() { // 等待者：尝试加入进行中的调用
			own := false
			v, err := g.Do(context.Background(), key, func() (int, error) {
				own = true // 竞争输了：领头者已经走了
				return -1, nil
			})
			done <- result{v, err, own}
		}()
		time.Sleep(10 * time.Millisecond) // 尽力而为；没加入上就重试
		close(release)

		res := <-done
		if res.ownFn {
			continue // 等待者没有加入这次 flight；换一个新的 key 重试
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

// runtime.Goexit 就是 t.Fatalf 走的路径：在测试里调用 t.Fatalf 的 loader
// 不能把一个虚假的 (zero, nil) 成功交给并发的等待者。
func TestSingleFlight_GoexitSurfacesErrorToWaiters(t *testing.T) {
	testAbnormalLeaderSurfacesErrorToWaiters(t, runtime.Goexit)
}

// TestSingleFlight_ReturnsValueAndError 覆盖最普通的透传：Do 原样返回 fn 的
// 值和错误。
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

// TestSingleFlight_WaiterDoesNotInheritLeadersCancellation：共享的那次运行
// 用的是领头者的 context。那个 context 结束时，自己的 context 仍未结束的
// 等待者不能拿到领头者的错误：它自己运行 fn。
//
// 领头者的 context 已经结束，这一点由 context 来判断，而不是由错误的措辞
// 来判断。context 可以带着它自己的原因被取消（context.WithCancelCause），
// 而 net/http 会用那个原因来报告以这种方式被取消的请求：这个错误既不是
// context.Canceled，也不是 context.DeadlineExceeded。加入的重试方式与
// testAbnormalLeaderSurfacesErrorToWaiters 里相同。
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
						// 在领头者走了之后运行。如果领头者那时已经被取消，
						// 那么这个调用方是先等待过它的。
						joined = leaderCtx.Err() != nil
						return 42, nil
					})
					done <- result{v, err, joined}
				}()
				time.Sleep(10 * time.Millisecond) // 尽力而为；没加入上就重试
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

// TestSingleFlight_WaiterStopsAtItsOwnDeadline：等待者受它自己的 context
// 约束，而不是受领头者耗时多久约束。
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
