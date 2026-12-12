package index

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestNotifyScoreConsistency 固定 Lua↔Go 之间的契约：notify 脚本把 uri
// 原封不动地存为 member，放在 score ts + seq/1e6 上，TimeSeqIDOfScore 再从
// 这个 score 里把 tsSeq 取回来。只有真实的 Redis 才能发现两者之间的偏差。
func TestNotifyScoreConsistency(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	const catalog = "users"

	uris := []string{"oss://bucket/users/a.dat", "oss://bucket/users/b.dat"}
	var issued []TimeSeqID
	for i, uri := range uris {
		id, err := x.Notify(ctx, catalog, uri)
		if err != nil {
			t.Fatalf("Notify #%d: %v", i+1, err)
		}
		issued = append(issued, id)
	}

	zs, err := rdb.ZRangeByScoreWithScores(ctx, x.deltaKey(catalog), &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
	if err != nil || len(zs) != 2 {
		t.Fatalf("zset = %v, %v; want the two writes", zs, err)
	}
	for i, z := range zs {
		got, err := decodeEntry(z.Member.(string), z.Score)
		if err != nil || z.Member != uris[i] || got != issued[i] || got.Score() != z.Score {
			t.Fatalf("entry %d is %q at %v, read as %v (%v); want %q at %v — the Lua score drifted from the Go decoder",
				i, z.Member, z.Score, got, err, uris[i], issued[i])
		}
	}
	if l := x.List(ctx, catalog); l.Err != nil || len(l.Deltas) != 2 || l.Deltas[0].URI != uris[0] || l.Deltas[1].TsSeq != issued[1] {
		t.Fatalf("List = %+v; want the two writes in order", l)
	}
}

// TestNotifyCommitsAHandleOnce：再次 notify 一次写入，会在日志里找到它的
// 条目并返回它已有的 tsSeq，既不追加，也不在别处留任何它自己的记录——不管
// 这期间写入了什么，也不管此后是否有快照吸收了它。让两次调用成为同一次
// 写入的是 uri。条目一旦不在日志里，同样的调用就是一次新的写入。
func TestNotifyCommitsAHandleOnce(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	notify := func(uri string) TimeSeqID {
		t.Helper()
		id, err := x.Notify(ctx, "users", uri)
		if err != nil {
			t.Fatalf("Notify: %v", err)
		}
		return id
	}
	entries := func() int64 { return rdb.ZCard(ctx, x.deltaKey("users")).Val() }

	a := notify("oss://bucket/users/a.dat")
	b := notify("oss://bucket/users/b.dat")
	if again := notify("oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}

	// 一个快照把两者都吸收了；条目留在日志里，直到一次 Collect。
	if err := x.AddSnap(ctx, "users", b, "oss://bucket/users/"+b.String()+".snap"); err != nil {
		t.Fatal(err)
	}
	if again := notify("oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat after a snapshot got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}
	if l := x.List(ctx, "users"); l.Err != nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want nothing past the snapshot", l)
	}

	// 索引里有日志、快照和分配器：别无其他。
	keys, _ := rdb.Keys(ctx, prefix+":*").Result()
	slices.Sort(keys)
	if want := []string{x.deltaKey("users"), x.snapKey("users"), x.allocKey("users")}; !slices.Equal(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}

	// 条目从日志里移除之后，这个 handle 会再次提交，成为最新的写入。
	if removed, err := x.RemoveDelta(ctx, "users", a); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	if again := notify("oss://bucket/users/a.dat"); again.Score() <= b.Score() || entries() != 2 {
		t.Fatalf("the repeat after the removal got %v with %d entries; want a new write after %v", again, entries(), b)
	}
}

// TestSnapRoundTrip：AddSnap 把快照记录为 catalog 自己的 zset
// "<prefix>:s:<catalog>" 的一个 member：member 就是 URI，别无其他，score
// 是截止点。一次 List 把它读回为当前快照，截止点取自 score。
func TestSnapRoundTrip(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	stop := write(t, x, "acme/users", 1)
	uri := snapURI("acme/users", stop)
	if err := x.AddSnap(ctx, "acme/users", stop, uri); err != nil {
		t.Fatalf("AddSnap: %v", err)
	}

	recs, err := rdb.ZRangeWithScores(ctx, prefix+":s:acme/users", 0, -1).Result()
	if err != nil || len(recs) != 1 || recs[0].Member != uri || recs[0].Score != stop.Score() {
		t.Fatalf("records = %+v, %v; want the one member %q at score %v", recs, err, uri, stop.Score())
	}

	got, err := liveSnap(ctx, x, "acme/users")
	if err != nil || got == nil {
		t.Fatalf("the live snapshot = %+v, %v", got, err)
	}
	if got.StopTsSeq != stop || got.URI != uri {
		t.Fatalf("got %+v, want stop=%v uri=%q", got, stop, uri)
	}
}

// TestLockSnap：快照保存锁同一时间只给一个调用方，一分钟后自己过期；
// AddSnap 把它释放，不论那个快照有没有被记录——保存到了这一步就是结束了。
// 锁是按 catalog 的。
func TestLockSnap(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x, ctx := New(rdb, prefix), context.Background()
	stop := write(t, x, "users", 1)

	if got, err := x.LockSnap(ctx, "users"); err != nil || !got {
		t.Fatalf("the first LockSnap = %v, %v; want the lock", got, err)
	}
	if got, err := x.LockSnap(ctx, "users"); err != nil || got {
		t.Fatalf("a second LockSnap = %v, %v; want it refused", got, err)
	}
	if got, err := x.LockSnap(ctx, "orders"); err != nil || !got {
		t.Fatalf("LockSnap of another catalog = %v, %v; want the lock", got, err)
	}
	if ttl, err := rdb.TTL(ctx, prefix+":l:users").Result(); err != nil || ttl <= 0 || ttl > time.Minute {
		t.Fatalf("the lock's ttl = %v, %v; want a minute at most", ttl, err)
	}

	for name, at := range map[string]TimeSeqID{
		"a snapshot that is recorded":     stop,
		"a snapshot that is not recorded": {Timestamp: stop.Timestamp, SeqID: stop.SeqID + 1}, // 日志里没有这个截止点
	} {
		if err := x.AddSnap(ctx, "users", at, snapURI("users", at)); err != nil {
			t.Fatalf("%s: AddSnap: %v", name, err)
		}
		if got, err := x.LockSnap(ctx, "users"); err != nil || !got {
			t.Fatalf("%s: LockSnap after it = %v, %v; want the lock, released by AddSnap", name, got, err)
		}
	}
}

// TestSnapLiveIsTheHighestStop：每个保存的快照都会被记录，当前快照是截止点
// 最高的那条记录。保存是异步的，并且在进程之间竞争，所以一个按更旧的截止点
// 算出的快照可能落地得晚：它会被记录，Collect 正是靠这一点才能找到它的
// 对象，而它永远不会成为读取使用的快照。同一个快照保存两次，只记录一次。
func TestSnapLiveIsTheHighestStop(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	older, newer, newest := write(t, x, "users", 1), write(t, x, "users", 2), write(t, x, "users", 3)

	for _, step := range []struct{ add, wantLive TimeSeqID }{
		{newer, newer},
		{older, newer}, // 落地得晚：被记录，但不是当前快照
		{newer, newer}, // 同一个快照再存一次
		{newest, newest},
	} {
		if err := x.AddSnap(ctx, "users", step.add, snapURI("users", step.add)); err != nil {
			t.Fatalf("AddSnap %v: %v", step.add, err)
		}
		if got, err := liveSnap(ctx, x, "users"); err != nil || got == nil || got.StopTsSeq != step.wantLive {
			t.Fatalf("after adding %v the live snapshot is %+v (%v), want the one at %v", step.add, got, err, step.wantLive)
		}
	}
	members, err := rdb.ZRange(ctx, x.snapKey("users"), 0, -1).Result()
	if err != nil || len(members) != 3 {
		t.Fatalf("records = %v, %v; want the three snapshots, oldest first", members, err)
	}
	for i, stop := range []TimeSeqID{older, newer, newest} {
		if want := snapURI("users", stop); members[i] != want {
			t.Errorf("record %d = %s, want %s", i, members[i], want)
		}
	}
}

// TestAddSnapNeedsTheDeltaItStopsAt：快照是在算出它的那次读取之后过一段
// 时间才保存的，而且只有当它截止的那次写入还在 catalog 的日志里时才会被
// 记录。就这一个条件，挡住了三样东西借一次晚到的保存回来：被移除的写入、
// 被删除的 catalog，以及被删除后又重新写入的 catalog 的旧内容。
func TestAddSnapNeedsTheDeltaItStopsAt(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()
	recorded := func() int64 { return rdb.ZCard(ctx, x.snapKey("users")).Val() }
	add := func(stop TimeSeqID) {
		t.Helper()
		if err := x.AddSnap(ctx, "users", stop, snapURI("users", stop)); err != nil {
			t.Fatalf("AddSnap %v: %v", stop, err)
		}
	}

	first, second := write(t, x, "users", 1), write(t, x, "users", 2)

	// 一个不属于 catalog 任何一次写入的截止点。
	add(TimeSeqID{Timestamp: second.Timestamp + 3600, SeqID: 1})
	if recorded() != 0 {
		t.Fatal("a snapshot that stops at no write of the catalog was recorded")
	}

	// 一次读取列出了两次写入；在它的保存落地之前，最新的那次写入被移除。
	if removed, err := x.RemoveDelta(ctx, "users", second); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	add(second)
	if snap, _ := liveSnap(ctx, x, "users"); snap != nil {
		t.Fatalf("a snapshot holding the removed write was recorded: %+v", snap)
	}
	// 移除之后的一次读取截止于第一次写入。
	add(first)
	if snap, err := liveSnap(ctx, x, "users"); err != nil || snap == nil || snap.StopTsSeq != first {
		t.Fatalf("the live snapshot = %+v, %v; want the one at %v", snap, err, first)
	}

	// catalog 被删除；删除之前的一次读取，它的保存在删除之后才落地。
	if deleted, err := x.DeleteCatalog(ctx, "users"); err != nil || !deleted {
		t.Fatalf("DeleteCatalog = %v, %v", deleted, err)
	}
	add(first)
	if recorded() != 0 {
		t.Fatal("a snapshot of the deleted catalog was recorded")
	}

	// 重新写入之后，catalog 在它以前有过的任何截止点上都没有写入。
	again := write(t, x, "users", 3)
	if again.Score() <= second.Score() {
		t.Fatalf("the catalog written again got %v, not later than %v from before the delete", again, second)
	}
	add(first)
	add(second)
	if recorded() != 0 {
		t.Fatal("a snapshot from before the delete was recorded in the catalog written again")
	}
	add(again)
	if snap, err := liveSnap(ctx, x, "users"); err != nil || snap == nil || snap.StopTsSeq != again {
		t.Fatalf("the live snapshot = %+v, %v; want the one at %v", snap, err, again)
	}
}

// TestSnapScoresLikeTheDeltaItStopsAt：快照截止于一个 delta，而读取列出的
// 是严格位于快照 score 之后的 delta。这两个 score 由同一个 Lua 表达式算出，
// 必须是直到最后一位都相同的数：快照的 score 哪怕低一丁点，读取就会把它的
// 最后一个 delta 应用两次，AddSnap 也会找不到它截止的那个 delta。
// 在一秒内最大的 seq 上检查，那里 score 的位数最多。
func TestSnapScoresLikeTheDeltaItStopsAt(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	// 分配器从它上次签发的那一对接着往下分配。
	if err := rdb.Set(ctx, x.allocKey("users"), "8589934590_999998", 0).Err(); err != nil {
		t.Fatal(err)
	}
	stop := write(t, x, "users", 1)
	if stop != (TimeSeqID{Timestamp: 8589934590, SeqID: 999999}) {
		t.Fatalf("Notify = %v; want 8589934590_999999", stop)
	}
	if err := x.AddSnap(ctx, "users", stop, snapURI("users", stop)); err != nil {
		t.Fatal(err)
	}
	delta, err := rdb.ZRangeWithScores(ctx, x.deltaKey("users"), 0, -1).Result()
	if err != nil || len(delta) != 1 {
		t.Fatalf("delta log = %v, %v", delta, err)
	}
	snap, err := rdb.ZRangeWithScores(ctx, x.snapKey("users"), 0, -1).Result()
	if err != nil || len(snap) != 1 || snap[0].Score != delta[0].Score || snap[0].Score != stop.Score() {
		t.Fatalf("snapshot score %v, delta score %v, Go score %v: all three must be equal", snap, delta[0].Score, stop.Score())
	}
	if l := x.List(ctx, "users"); l.Err != nil || l.Snap == nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want the snapshot and no delta after it", l)
	}
	next := write(t, x, "users", 2)
	if l := x.List(ctx, "users"); l.Err != nil || len(l.Deltas) != 1 || l.Deltas[0].TsSeq != next {
		t.Fatalf("List after one more write = %+v; want exactly that write", l)
	}
}

// TestRemoveDelta 在真实的 Redis 上固定精确移除的契约：恰好是给定 tsSeq 的
// 那个条目消失，其他 score 上的相邻条目保留，第二次调用（或一个假的
// tsSeq）什么也不移除。
func TestRemoveDelta(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	const catalog = "users"
	const uri = "oss://bucket/users/abc.dat"

	var stops []TimeSeqID
	for i := 0; i < 3; i++ {
		ts, err := x.Notify(ctx, catalog, fmt.Sprintf("%s%d", uri, i))
		if err != nil {
			t.Fatalf("Notify #%d: %v", i, err)
		}
		stops = append(stops, ts)
	}

	// 不存在的 tsSeq → false，什么都没动。
	removed, err := x.RemoveDelta(ctx, catalog, TimeSeqID{Timestamp: stops[0].Timestamp + 1000, SeqID: 1})
	if err != nil || removed {
		t.Fatalf("bogus tsSeq: removed=%v err=%v, want false/nil", removed, err)
	}

	// 移除中间的条目。
	removed, err = x.RemoveDelta(ctx, catalog, stops[1])
	if err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v, want true/nil", removed, err)
	}
	// 第二次调用：已经不在了。
	removed, err = x.RemoveDelta(ctx, catalog, stops[1])
	if err != nil || removed {
		t.Fatalf("second RemoveDelta: removed=%v err=%v, want false/nil", removed, err)
	}

	// 相邻条目还在，顺序不变。
	rr := x.List(ctx, catalog)
	if rr.Err != nil {
		t.Fatalf("List: %v", rr.Err)
	}
	if len(rr.Deltas) != 2 || rr.Deltas[0].TsSeq != stops[0] || rr.Deltas[1].TsSeq != stops[2] {
		t.Fatalf("survivors = %+v, want [%v %v]", rr.Deltas, stops[0], stops[2])
	}
}

// TestDeleteCatalog：DeleteCatalog 移除 delta 日志和每一条快照记录；对一个
// 什么都没有的 catalog，它什么也不移除。tsSeq 分配器留下，这样重新写入的
// catalog 永远不会重复一个 tsSeq。
func TestDeleteCatalog(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	if deleted, err := x.DeleteCatalog(ctx, "nobody"); err != nil || deleted {
		t.Fatalf("DeleteCatalog of nothing = %v, %v", deleted, err)
	}
	if keys := rdb.Keys(ctx, prefix+":*").Val(); len(keys) != 0 {
		t.Fatalf("deleting a catalog that holds nothing left keys: %v", keys)
	}

	stop := write(t, x, "users", 1)
	if err := x.AddSnap(ctx, "users", stop, snapURI("users", stop)); err != nil {
		t.Fatal(err)
	}
	if deleted, err := x.DeleteCatalog(ctx, "users"); err != nil || !deleted {
		t.Fatalf("DeleteCatalog = %v, %v", deleted, err)
	}
	if n := rdb.Exists(ctx, x.deltaKey("users"), x.snapKey("users")).Val(); n != 0 {
		t.Fatalf("%d of the catalog's log and snapshot keys are left", n)
	}
	if l := x.List(ctx, "users"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 0 {
		t.Fatalf("after the delete: %+v; want an empty catalog", l)
	}
	if last := rdb.Get(ctx, x.allocKey("users")).Val(); last != stop.String() {
		t.Fatalf("the allocator holds %q after the delete, want the last tsSeq issued, %s", last, stop)
	}
	if deleted, err := x.DeleteCatalog(ctx, "users"); err != nil || deleted {
		t.Fatalf("a second DeleteCatalog = %v, %v; want nothing left to delete", deleted, err)
	}
}
