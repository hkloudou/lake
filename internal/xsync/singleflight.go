package xsync

import (
	"context"
	"fmt"
	"sync"
)

// SingleFlight 对同一个 key 下的并发调用去重——每个 key 同一时刻只有一次
// fn 调用在运行；等待者共享它的结果。
//
// 每个调用方只受它自己的 context 约束。context 结束的等待者停止等待；而且
// 等待者不继承领头者的取消：如果共享的那次运行失败时领头者的 context 已经
// 结束，那么自己的 context 仍未结束的等待者会自己运行 fn。
//
// 领头者是否已经放弃，是去问它的 context，而不是从错误里读出来。一个带着
// 自己的 cause 被取消的 context（context.WithCancelCause），从 net/http 里
// 出来时就是那个 cause，它不是 context 错误，会被当成工作本身的失败。再
// 运行一次 fn，是这里的每种用法都承受得起的：fn 获取数据，或者根据获取到的
// 数据做计算，做两次留下的结果与做一次相同。
//
// 如果 fn 没有正常完成（发生 panic，或通过 runtime.Goexit 退出），异常退出
// 会在领头的调用方里继续传播，等待者则收到一个明确的错误。零值可以直接
// 使用。
type SingleFlight[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

type call[T any] struct {
	done chan struct{} // val、err 和 left 都设置好之后关闭
	val  T
	err  error
	left bool // fn 返回时领头者的 context 已经结束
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
			continue // 放弃的是领头者，不是这个调用方
		}
		return running.val, running.err
	}

	// 即使 fn 永远不返回（panic，或 runtime.Goexit——例如 loader 里的一次
	// t.Fatalf），清理也必须执行：否则 key 会留在 map 里，以后的每个等待者
	// 都会永远阻塞。在这两种异常情况下，等待者得到的是一个明确的错误——而
	// 不是 (zero, nil)，后者与一次产生了零值的成功调用（例如一个空的缓存
	// 条目）无法区分。检测这一点靠的是 completed 标志，而不是 recover()：
	// recover() 看不到 Goexit，而不做 recover 能让 panic 原样在这个（领头的）
	// 调用方里继续传播。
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
