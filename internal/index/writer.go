package index

import (
	"context"
	"fmt"
	"strconv"
)

// Notify 提交一个已经上传的 delta：它分配一个 TimeSeqID 并追加条目（见
// notifyScript）。对同一个 uri 的重复调用会返回第一次调用提交的 tsSeq，
// 只要那个条目还在日志里。
func (x *Index) Notify(ctx context.Context, catalog, uri string) (TimeSeqID, error) {
	res, err := luaNotify.Run(ctx, x.rdb,
		[]string{x.deltaKey(catalog), x.snapKey(catalog), x.allocKey(catalog)}, uri,
	).Slice()
	if err != nil {
		return TimeSeqID{}, fmt.Errorf("notify: %w", err)
	}
	if len(res) != 2 {
		return TimeSeqID{}, fmt.Errorf("notify: unexpected reply %v", res)
	}
	ts, ok1 := res[0].(int64)
	seq, ok2 := res[1].(int64)
	if !ok1 || !ok2 {
		return TimeSeqID{}, fmt.Errorf("notify: unexpected reply %v", res)
	}
	return TimeSeqID{Timestamp: ts, SeqID: seq}, nil
}

// AddSnap 记录 catalog 的一个快照：它的 uri，以它的截止点为 score——仅当
// 它截止的那个 delta 还在 catalog 的日志里时才记录（见 addSnapScript）。
// score 最高的记录是当前快照，所以截止点更旧的记录会被记下，但永远不会被
// 读到。被拒绝时是一次静默的空操作，刚写入的那个快照对象此后就没有任何
// 地方指向它。
func (x *Index) AddSnap(ctx context.Context, catalog string, stop TimeSeqID, uri string) error {
	return luaAddSnap.Run(ctx, x.rdb, []string{x.snapKey(catalog), x.deltaKey(catalog)}, uri, scoreArg(stop)).Err()
}

// scoreArg 是作为 Redis 参数的 tsSeq 的 score：能读回同一个 double 的最短
// 文本。
func scoreArg(t TimeSeqID) string {
	return strconv.FormatFloat(t.Score(), 'f', -1, 64)
}

// RemoveDelta 删除给定 tsSeq 的 delta 条目：也就是它的 score 上唯一的那个
// 条目，因为一个 catalog 里没有两次写入共用一个 tsSeq。存储里的 body 对象
// 不受影响。返回是否移除了一个条目。
func (x *Index) RemoveDelta(ctx context.Context, catalog string, tsSeq TimeSeqID) (bool, error) {
	at := scoreArg(tsSeq)
	n, err := x.rdb.ZRemRangeByScore(ctx, x.deltaKey(catalog), at, at).Result()
	if err != nil {
		return false, fmt.Errorf("remove delta: %w", err)
	}
	return n > 0, nil
}

// DeleteCatalog 在一步之内移除 catalog 的 delta 日志和快照记录。存储里的
// 对象不受影响。tsSeq 分配器留下，按它自己的 TTL 过期：只要它还在，重新
// 写入的 catalog 得到的 tsSeq 就晚于它以前有过的任何一个，所以被删除的
// catalog 的快照或缓存值绝不会被当成新 catalog 的。返回这个 catalog 是否有
// 任何索引状态。
func (x *Index) DeleteCatalog(ctx context.Context, catalog string) (bool, error) {
	n, err := x.rdb.Del(ctx, x.snapKey(catalog), x.deltaKey(catalog)).Result()
	if err != nil {
		return false, fmt.Errorf("delete catalog: %w", err)
	}
	return n > 0, nil
}
