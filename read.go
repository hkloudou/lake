package lake

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/merge"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// readData 并行加载快照和各个 delta 的 body，把它们合并，并且——在配置了
// 快照目标、新 delta 又足够多时——异步保存一个新快照。
func (c *Client) readData(ctx context.Context, list *ListResult) ([]byte, error) {
	c.emitEvent(list.catalog, "Read", nil)
	if list.Err != nil {
		return nil, list.Err
	}

	// 快照和 delta 同时获取，第一个失败的获取结束这次读取：fail 留下它的
	// 错误，并取消其余的获取。这样，无法使用的 delta 就会被如实报告出来，
	// 而且立刻报告，快照迟迟不来时也一样。
	//
	// 错误留在这里，不作为 cause 交给 context。一次获取可能与这个 catalog
	// 的另一次读取共享（缓存的 single flight），而取消的原因会被当作那次
	// 获取的错误返回：带了 cause，另一次读取拿到的就会是这次读取的失败。
	// 不带 cause 地取消，另一次读取看到的是这一次放弃了，于是自己去获取。
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		base  = []byte("{}")
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	fail := func(err error) { once.Do(func() { first = err; cancel() }) }
	if list.LatestSnap != nil {
		wg.Go(func() {
			var err error
			if base, err = c.fetchSnap(ctx, list.LatestSnap.URI); err != nil {
				fail(fmt.Errorf("load snapshot: %w", err))
			}
		})
	}
	c.fillBodies(ctx, list.Entries, func(err error) { fail(fmt.Errorf("load deltas: %w", err)) })
	wg.Wait()
	if first != nil {
		return nil, first
	}
	if err := ctx.Err(); err != nil {
		return nil, err // 没有任何失败，是调用方放弃了：并非每个 delta 都已获取
	}
	result, err := merge.Merge(base, list.Entries)
	if err != nil {
		return nil, fmt.Errorf("merge catalog %s: %w", list.catalog, err)
	}

	// 在一个脱离的 context 上发出后就不管了（一次中止的 Read 不能取消一个
	// 让之后每个读取方都受益的快照），每个 catalog 最多有一次保存在进行中。
	// goroutine 拿到的是一份私有副本：保存还在读的时候，调用方可能会修改
	// result。
	if c.snapProvider != "" && len(list.Entries) >= c.snapMinDeltas {
		if _, busy := c.snapSaving.LoadOrStore(list.catalog, struct{}{}); !busy {
			last, data := list.Entries[len(list.Entries)-1], append([]byte(nil), result...)
			_, _, lastPath, _ := objkey.ParseURI(last.URI)
			go func() {
				defer c.snapSaving.Delete(list.catalog)
				c.saveSnapshotAsync(list.catalog, objkey.ShardOf(lastPath), last.TsSeq, data)
			}()
		}
	}
	return result, nil
}

// fillBodies 加载每个尚未加载的 delta，同时最多 10 个，在它启动的获取都
// 结束时返回。哪一个失败了，就在失败的那一刻交给 fail。fail 会结束 ctx，
// 而 ctx 一旦结束就不再启动任何获取——所以返回本身并不说明是否每个
// delta 都已加载：调用方从 fail 和 ctx 得知。
func (c *Client) fillBodies(ctx context.Context, deltas []index.DeltaInfo, fail func(error)) {
	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, 10)
	)
	for i := range deltas {
		d := &deltas[i]
		if len(d.Body) > 0 {
			continue
		}
		// 已知并接受：先等空位，再看 ctx。进行中的获取在 ctx 被取消后会马上
		// 返回，所以在一次失败或一次取消之后，这段等待就是其中一个获取察觉
		// 到它所花的时间。
		sem <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := c.fetchDelta(ctx, d); err != nil {
				fail(err)
			}
		})
	}
	wg.Wait()
}

// fetchDelta 从对象加载一次写入：body，以及从上传签名时带上的元数据里
// 取出的字段路径和合并类型。对象是空的，或者没有带这些元数据，都是一个
// 有自己措辞的错误——否则读取会永远重新获取它，或者把它合并到它本来
// 绝不该去的地方。
func (c *Client) fetchDelta(ctx context.Context, d *index.DeltaInfo) (err error) {
	defer recovered(d.URI, &err)
	st, path, err := c.locate(storage.Delta, d.URI)
	if err != nil {
		return fmt.Errorf("load delta %s: %w", d.TsSeq, err)
	}
	withMeta, ok := st.(storage.MetaGetter)
	if !ok {
		return fmt.Errorf("load delta %s at %s: %w", d.TsSeq, d.URI, storage.ErrMetaNotSupported)
	}
	data, meta, err := withMeta.GetWithMeta(ctx, path)
	if err != nil {
		return fmt.Errorf("load delta %s: %w", d.TsSeq, err)
	}
	mt, _ := strconv.Atoi(meta[metaMergeType])
	switch {
	case len(data) == 0:
		err = errors.New("is empty")
	case MergeType(mt) < MergeTypeReplace || MergeType(mt) > MergeTypeRFC7396:
		err = fmt.Errorf("has no merge type in its metadata (%s=%q)", metaMergeType, meta[metaMergeType])
	default:
		if err = utils.ValidateFieldPath(meta[metaPath]); err != nil {
			err = fmt.Errorf("has no field path in its metadata (%s=%q)", metaPath, meta[metaPath])
		}
	}
	if err != nil {
		return fmt.Errorf("delta %s: object at %s %w (unblock with RemoveDelta %q)", d.TsSeq, d.URI, err, d.TsSeq.String())
	}
	d.Path, d.MergeType, d.Body = meta[metaPath], MergeType(mt), data
	return nil
}

// fetchSnap 获取 uri 处的快照。
func (c *Client) fetchSnap(ctx context.Context, uri string) (data []byte, err error) {
	defer recovered(uri, &err)
	st, path, err := c.locate(storage.Snap, uri)
	if err != nil {
		return nil, err
	}
	// 空对象不是文档，Lake 也从不保存空对象。如果把它当作什么都没有来合并，
	// 下一次写入就会成为整个 catalog，并被保存为它的快照，丢掉的那个快照里
	// 有过的一切就永远没了。
	if data, err = st.Get(ctx, path); err == nil && len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("snapshot %s is empty", uri)
	}
	return data, err
}

// locate 通过 Resolver 解析 provider://bucket/path：它指向的存储，以及
// 对象在其中的路径。
func (c *Client) locate(kind storage.Kind, uri string) (storage.Storage, string, error) {
	provider, bucket, path, err := objkey.ParseURI(uri)
	if err != nil {
		return nil, "", err
	}
	st, err := c.storageFor(kind, provider, bucket)
	return st, path, err
}

// recovered 由一次获取用 defer 调用，把 Resolver 或后端里的 panic 变成
// 这次获取的错误。获取运行在 readData 启动的 goroutine 上，调用方自己的
// recover 够不着它们，那里的 panic 会让进程结束。
func recovered(uri string, err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("storage panicked fetching %s: %v", uri, r)
	}
}
