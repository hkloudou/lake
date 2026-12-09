package lake

import (
	"context"
	"sync/atomic"
	"testing"
)

// What RemoveDelta does to derived state — snapshots and cached samples —
// pinned end to end against Redis. It is exact when the removed write is the
// catalog's newest, which is also what a poison delta amounts to: nothing
// could be computed past it. It is not exact for an older write that reads
// fine, and these tests say so.

// TestSampleAfterRemoval_Redis: a cached sample is served while the newest
// tsSeq of its inputs is unchanged. Removing the newest write changes it,
// and the sample recomputes. Removing an older write does not: the sample
// computed with that write is served until the catalog's next write.
func TestSampleAfterRemoval_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"b":2}`)

	var runs atomic.Int64
	sampler := NewSampler("views", oneCatalog,
		func(context.Context, string, []*ListResult) (int, error) { return int(runs.Add(1)), nil })
	sample := func(want int, when string) {
		t.Helper()
		if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != want {
			t.Fatalf("Sample %s: v=%d err=%v, want %d", when, v, err, want)
		}
	}
	remove := func(i int) {
		t.Helper()
		list := c.List(ctx, "users")
		if removed, err := c.RemoveDelta(ctx, "users", list.Entries[i].TsSeq.String()); err != nil || !removed {
			t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
		}
	}
	sample(1, "first")

	remove(1) // the newest
	sample(2, "after the newest write was removed (recompute)")
	sample(2, "again (cached)")

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"c":3}`)
	sample(3, "after a write (recompute)")

	remove(0) // an older one: the newest tsSeq stays
	sample(3, "after an older write was removed (still the cached value)")
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"d":4}`)
	sample(4, "after the next write (recompute)")
}

// TestSampleForeignEntryRejected_Redis: whatever sits in the memo field — an
// entry for another version, or something that is not an entry at all — is
// recomputed over, never served.
func TestSampleForeignEntryRejected_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)

	for name, planted := range map[string]string{
		"other version": `{"v":"users@1_1","d":111}`,
		"no version":    `{"d":111}`,
		"not an entry":  `[12.5,1700,"0",111]`,
		"not json":      `garbage`,
	} {
		if err := c.sampleRdb.HSet(ctx, c.idx.SampleKey("views"), `"users"`, planted).Err(); err != nil {
			t.Fatalf("%s: plant entry: %v", name, err)
		}
		var runs atomic.Int64
		sampler := NewSampler("views", oneCatalog,
			func(context.Context, string, []*ListResult) (int, error) { runs.Add(1); return 222, nil })
		if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 222 || runs.Load() != 1 {
			t.Fatalf("%s: Sample: v=%d err=%v runs=%d, want recomputed 222", name, v, err, runs.Load())
		}
	}
}

// TestRemoveDeltaBlocksStaleSnapshot_Redis: a snapshot computed from a read
// that listed the since-removed newest delta must not land — it stops at a
// write that is no longer in the log. One from a post-removal read lands
// normally.
func TestRemoveDeltaBlocksStaleSnapshot_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"secret":true}`)

	list := c.List(ctx, "users")
	stop := list.Entries[0].TsSeq
	if removed, err := c.RemoveDelta(ctx, "users", stop.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if _, err := c.saveSnapshot(ctx, "users", stop, []byte(`{"secret":true}`)); err != nil {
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
	if _, err := c.saveSnapshot(ctx, "users", list.Entries[0].TsSeq, []byte(`{"clean":true}`)); err != nil {
		t.Fatalf("fresh saveSnapshot: %v", err)
	}
	snap, err := liveSnap(ctx, c, "users")
	if err != nil || snap == nil || snap.StopTsSeq != list.Entries[0].TsSeq {
		t.Fatalf("fresh snapshot missing or at wrong stop: snap=%+v err=%v", snap, err)
	}
}

// TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight_Redis is the limit
// of RemoveDelta, stated as a test. Removing a write that is not the newest
// leaves the stop of a read in flight in the log, so the snapshot that read
// saves is recorded, with the removed write in it. A delta that fails every
// read cannot be in this position: no read gets as far as a snapshot.
func TestRemoveDeltaOfAnOlderWriteDoesNotStopAReadInFlight_Redis(t *testing.T) {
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

	if _, err := c.saveSnapshot(ctx, "users", inFlight.Entries[1].TsSeq, []byte(`{"a":1,"b":2}`)); err != nil {
		t.Fatalf("saveSnapshot of the read in flight: %v", err)
	}
	if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"a":1,"b":2}` {
		t.Fatalf("read after that snapshot = %s, %v; the removed write is expected back", got, err)
	}
}
