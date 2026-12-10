package lake

import (
	"testing"
)

// TestRemoveDeltaBlocksStaleSnapshot: a snapshot computed from a read
// that listed the since-removed newest delta must not land — it stops at a
// write that is no longer in the log. One from a post-removal read lands
// normally.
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

// TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight is the limit
// of RemoveDelta, stated as a test. Removing a write that is not the newest
// leaves the stop of a read in flight in the log, so the snapshot that read
// saves is recorded, with the removed write in it. A delta that fails every
// read cannot be in this position: no read gets as far as a snapshot.
func TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeRFC7396, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeRFC7396, `{"b":2}`)

	inFlight := c.List(ctx, "users") // listed both writes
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

// TestRemoveDeltaOfWhatIsNotThere: removing from a catalog that does not
// exist, or a tsSeq no write has, removes nothing, says so, and leaves no
// key behind — a mistyped call changes nothing.
func TestRemoveDeltaOfWhatIsNotThere(t *testing.T) {
	c, store, ctx := newMemClient(t)

	if removed, err := c.RemoveDelta(ctx, "no-such-catalog", "1700000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(missing) = %v, %v; want false, nil", removed, err)
	}
	if keys, err := c.rdb.Keys(ctx, c.idx.Prefix()+":*").Result(); err != nil || len(keys) != 0 {
		t.Fatalf("a removal from a nonexistent catalog left keys: %v (err=%v)", keys, err)
	}

	// A real catalog with the WRONG tsSeq must also stay state-free.
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	if removed, err := c.RemoveDelta(ctx, "users", "1600000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(wrong tsSeq) = %v, %v; want false, nil", removed, err)
	}
	if n := len(c.List(ctx, "users").Entries); n != 1 {
		t.Fatalf("a removal with the wrong tsSeq changed the log: %d entries, want 1", n)
	}

	// And the real removal still works end to end.
	list := c.List(ctx, "users")
	if removed, err := c.RemoveDelta(ctx, "users", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("real RemoveDelta = %v, %v; want true, nil", removed, err)
	}
}
