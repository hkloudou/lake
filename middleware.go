package lake

// EventHandler 围绕 Lake 的各项操作被调用，用于日志 / 监控。
//
// 处理函数必须可以安全地并发使用，并且应该快、不 panic：有些事件是从
// Lake 内部的 goroutine 发出的——Batch 的 loader 工作 goroutine
// （SampleCacheError）和异步保存快照的 goroutine（SnapshotError），
// 后者可能在触发它的 Read 已经返回之后才发出。
type EventHandler func(catalog, event string, attrs map[string]any)

// Use 注册一个事件处理函数；处理函数按注册顺序运行。处理函数列表放在
// 一个原子指针后面，写时复制，所以任何时候调用 Use 都是安全的——包括
// 在正在使用的 Client 上——而 emitEvent 在热路径上始终只是一次原子
// 加载。处理函数为 nil 时 panic。
func (c *Client) Use(h EventHandler) {
	if h == nil {
		panic("lake: Use requires an EventHandler")
	}
	c.useMu.Lock()
	defer c.useMu.Unlock()
	var next []EventHandler
	if old := c.handlers.Load(); old != nil {
		next = append(next, *old...)
	}
	next = append(next, h)
	c.handlers.Store(&next)
}

func (c *Client) emitEvent(catalog, event string, attrs map[string]any) {
	hs := c.handlers.Load()
	if hs == nil {
		return
	}
	for _, h := range *hs {
		h(catalog, event, attrs)
	}
}
