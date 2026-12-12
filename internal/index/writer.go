package index

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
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
//
// 它同时释放 catalog 的快照保存锁（见 LockSnap）。
func (x *Index) AddSnap(ctx context.Context, catalog string, stop TimeSeqID, uri string) error {
	return luaAddSnap.Run(ctx, x.rdb, []string{x.snapKey(catalog), x.deltaKey(catalog), x.lockKey(catalog)}, uri, scoreArg(stop)).Err()
}

// snapLockTTL 是快照保存锁多久之后自己过期。它是固定的。
const snapLockTTL = time.Minute

// LockSnap 为 catalog 的一次快照保存取锁，并返回有没有取到。锁是一个键，
// 只在它不存在时才设置，一分钟后自己过期。
//
// 这把锁只是一项节省。Lake 被许多互不知晓的进程同时调用：它们同时读到同一次
// 新写入，合并出同一份文档，也都想把它保存为快照。有了锁，只有一个进程
// 上传那份文档。没有任何东西依赖它：锁丢了、过期了，最坏也只是同一个快照
// 多存一次（见 README 的原则 8）。所以它没有持有者标识，也不续期。
//
// 保存结束时，AddSnap 把锁删掉。保存失败时锁留到过期：在那之前，不管是
// 哪个进程，都不再为这个 catalog 尝试保存。这样，快照存储出故障时，不是
// 每次读取都把整份文档再上传一遍。
func (x *Index) LockSnap(ctx context.Context, catalog string) (bool, error) {
	err := x.rdb.SetArgs(ctx, x.lockKey(catalog), 1, redis.SetArgs{Mode: "NX", TTL: snapLockTTL}).Err()
	if err == redis.Nil {
		return false, nil // 锁已经在了
	}
	return err == nil, err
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
