package lake

import (
	"context"
	"fmt"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
)

// snapSaveTimeout 给异步保存设了时限，这样卡住的后端就不能永远占着
// goroutine、它的文档缓冲区和这个 catalog 的保存名额。
const snapSaveTimeout = 5 * time.Minute

// IterateSnaps 把每个 catalog 的当前快照逐个交给 fn，fn 返回 false 时
// 停止。每个 snap.URI 都是完整的对象定位符，所以备份工具可以把快照直接
// 复制到归档。它靠扫描 Redis 的键空间来找 catalog，所以开销与数据库里的
// 全部键成正比，而且同一个 catalog 可能被交出两次。
func (c *Client) IterateSnaps(ctx context.Context, fn func(catalog string, snap SnapInfo) bool) error {
	return c.idx.IterateSnaps(ctx, fn)
}

// saveSnapshotAsync 是给读取路径上那个脱离的 goroutine 用的
// saveSnapshot：受 snapSaveTimeout 限制，而且存储后端或事件处理函数里的
// panic 会被报告出来，而不是杀死进程（这里没有调用方的栈可以在上面
// recover）。
func (c *Client) saveSnapshotAsync(catalog, shard string, stop index.TimeSeqID, data []byte) {
	defer func() {
		if r := recover(); r != nil {
			defer func() { _ = recover() }() // 处理函数在这个事件上也 panic
			c.emitEvent(catalog, "SnapshotError", map[string]any{"stop": stop.String(), "err": fmt.Sprintf("panic: %v", r)})
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), snapSaveTimeout)
	defer cancel()
	// 别的进程可能正在保存同一份快照：先取锁，取不到就不保存（见
	// index.LockSnap）。取到之后，保存结束时锁由 AddSnap 释放；保存失败则
	// 留到它自己过期，这一分钟里不会再为这个 catalog 尝试保存。
	locked, err := c.idx.LockSnap(ctx, catalog)
	if err != nil {
		c.emitEvent(catalog, "SnapshotError", map[string]any{"stop": stop.String(), "err": "snapshot lock: " + err.Error()})
		return
	}
	if !locked {
		return
	}
	_, _ = c.saveSnapshot(ctx, catalog, shard, stop, data)
}

// saveSnapshot 上传快照对象，并把它记录到索引里——只在它截止的那次写入
// 仍在 catalog 的日志里时才记录（如果在产生 data 的那次读取之后，
// catalog 被删除了，或者那次写入被移除了，AddSnap 会丢弃这条记录）。
// 已记录的快照里截止点最晚的那个就是当前快照，所以迟到的保存不会取代
// 更新的快照。按设计，失败对用户不可见（下一次读取会重新生成）；有一个
// "SnapshotError" 事件报告它。
//
// shard 是快照截止的那次写入的分片前缀，没有则为 ""：快照存放在同一个
// 前缀之下，所以写入被分散开的 catalog，它的快照也跟着分散开。
func (c *Client) saveSnapshot(ctx context.Context, catalog, shard string, stop index.TimeSeqID, data []byte) (uri string, err error) {
	defer func() {
		if err != nil {
			c.emitEvent(catalog, "SnapshotError", map[string]any{"stop": stop.String(), "err": err.Error()})
		}
	}()
	path := shard + objkey.SnapPath(catalog, stop.String())
	st, err := c.storageFor(storage.Snap, c.snapProvider, c.snapBucket)
	if err != nil {
		return "", fmt.Errorf("resolve snap target: %w", err)
	}
	if err := st.Put(ctx, path, data); err != nil {
		return "", fmt.Errorf("save snapshot: %w", err)
	}
	uri = objkey.BuildURI(c.snapProvider, c.snapBucket, path)
	if err := c.idx.AddSnap(ctx, catalog, stop, uri); err != nil {
		return "", fmt.Errorf("index snapshot: %w", err)
	}
	return uri, nil
}
