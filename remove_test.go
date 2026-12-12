package lake

import (
	"testing"
)

// TestRemoveDeltaBlocksStaleSnapshot：如果一次读取列出了最新的 delta，而
// 这个 delta 此后被移除，那么由这次读取算出的快照不得落地——它的截止点是
// 一次已经不在日志里的写入。由移除之后的读取算出的快照则正常落地。
func TestRemoveDeltaBlocksStaleSnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"secret":true}`)

	list := c.List(ctx, "users")
	stop := list.Entries[0].TsSeq
	if removed, err := c.RemoveDelta(ctx, "users", stop.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if _, err := c.saveSnapshot(ctx, "users", "", stop, []byte(`{"secret":true}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	if snap, _ := liveSnap(ctx, c, "users"); snap != nil {
		t.Fatalf("stale snapshot resurrected the removed delta: %+v", snap)
	}

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"clean":true}`)
	list = c.List(ctx, "users")
	if list.Entries[0].TsSeq.Score() <= stop.Score() {
		t.Fatalf("the write after the removal got %v, not later than the removed %v", list.Entries[0].TsSeq, stop)
	}
	if _, err := c.saveSnapshot(ctx, "users", "", list.Entries[0].TsSeq, []byte(`{"clean":true}`)); err != nil {
		t.Fatalf("fresh saveSnapshot: %v", err)
	}
	snap, err := liveSnap(ctx, c, "users")
	if err != nil || snap == nil || snap.StopTsSeq != list.Entries[0].TsSeq {
		t.Fatalf("fresh snapshot missing or at wrong stop: snap=%+v err=%v", snap, err)
	}
}

// TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight 是 RemoveDelta 的
// 限制，以测试的形式写明。移除一次不是最新的写入时，进行中的读取的截止点
// 仍留在日志里，所以那次读取保存的快照会被记录下来，其中包含被移除的写入。
// 一个让每次读取都失败的 delta 不可能处于这种位置：没有哪次读取能走到
// 生成快照那一步。
func TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeRFC7396, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeRFC7396, `{"b":2}`)

	inFlight := c.List(ctx, "users") // 列出了两次写入
	if removed, err := c.RemoveDelta(ctx, "users", inFlight.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if after := c.List(ctx, "users"); after.Err != nil || len(after.Entries) != 1 || after.Entries[0].TsSeq != inFlight.Entries[1].TsSeq {
		t.Fatalf("the log after the removal = %+v; want the second write only", after.Entries)
	}

	if _, err := c.saveSnapshot(ctx, "users", "", inFlight.Entries[1].TsSeq, []byte(`{"a":1,"b":2}`)); err != nil {
		t.Fatalf("saveSnapshot of the read in flight: %v", err)
	}
	if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"a":1,"b":2}` {
		t.Fatalf("read after that snapshot = %s, %v; the removed write is expected back", got, err)
	}
}

// TestRemoveDeltaOfWhatIsNotThere：从不存在的 catalog 里移除，或者移除一个
// 没有任何写入拥有的 tsSeq，都不会移除任何东西，会如实说明，也不留下任何
// 键——一次敲错的调用什么都不改变。
func TestRemoveDeltaOfWhatIsNotThere(t *testing.T) {
	c, store, ctx := newMemClient(t)

	if removed, err := c.RemoveDelta(ctx, "no-such-catalog", "1700000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(missing) = %v, %v; want false, nil", removed, err)
	}
	if keys, err := redisOf(c).Keys(ctx, keyOf(c, ":*")).Result(); err != nil || len(keys) != 0 {
		t.Fatalf("a removal from a nonexistent catalog left keys: %v (err=%v)", keys, err)
	}

	// 真实的 catalog 配上错误的 tsSeq，同样不得改变任何状态。
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	if removed, err := c.RemoveDelta(ctx, "users", "1600000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(wrong tsSeq) = %v, %v; want false, nil", removed, err)
	}
	if n := len(c.List(ctx, "users").Entries); n != 1 {
		t.Fatalf("a removal with the wrong tsSeq changed the log: %d entries, want 1", n)
	}

	// 而真正的移除仍然能端到端地完成。
	list := c.List(ctx, "users")
	if removed, err := c.RemoveDelta(ctx, "users", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("real RemoveDelta = %v, %v; want true, nil", removed, err)
	}
}
