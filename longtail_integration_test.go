package lake

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
)

// TestNotifyMonotonicAcrossClockRegression_Redis pins the allocator floor: a
// Redis clock that steps BACKWARDS (failover to a lagging replica, NTP step)
// must not mint a tsSeq at-or-below anything already issued — duplicates
// would break RemoveDelta targeting and merge order, and a score below the
// snap stop would make an acknowledged write invisible to every read (and
// to any operator trim up to the snapshot).
func TestNotifyMonotonicAcrossClockRegression_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)

	// Simulate "the clock used to be 1h ahead": plant an allocator value in
	// the future, as if issued before a 1-hour backwards step.
	future := time.Now().Unix() + 3600
	if err := c.rdb.Set(ctx, c.idx.Prefix()+":seq:users",
		index.TimeSeqID{Timestamp: future, SeqID: 41}.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)
	list := c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 1 {
		t.Fatalf("List: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got := list.Entries[0].TsSeq
	if got.Timestamp != future || got.SeqID != 42 {
		t.Fatalf("tsSeq = %s, want %d_42 (continuation after the planted floor)", got, future)
	}

	// Stale-allocator floor: a writer that does not maintain the allocator
	// (an older binary in a rolling deploy) may have appended NEWER deltas
	// than the allocator records. The next allocation must still sort after
	// the newest visible delta, never after the stale allocator alone.
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":2}`)
	newest := c.List(ctx, "users").Entries[1].TsSeq
	stale := index.TimeSeqID{Timestamp: newest.Timestamp - 3600, SeqID: 1}
	if err := c.rdb.Set(ctx, c.idx.Prefix()+":seq:users", stale.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":3}`)
	list = c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 3 {
		t.Fatalf("List after stale allocator: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got3 := list.Entries[2].TsSeq
	if !(got3.Timestamp > newest.Timestamp || (got3.Timestamp == newest.Timestamp && got3.SeqID > newest.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after the newest visible delta %s (stale allocator trusted alone)", got3, newest)
	}

	// Snap-stop floor: even with the allocator key gone (expired), a write
	// must sort strictly after the snapshot bound or it is unreadable.
	stop := index.TimeSeqID{Timestamp: time.Now().Unix() + 7200, SeqID: 7}
	if err := c.idx.AddSnap(ctx, "users2", stop, "mem://snaps/x", "0"); err != nil {
		t.Fatal(err)
	}
	writeDelta(t, c, store, "users2", "/", MergeTypeReplace, `{"n":2}`)
	list2 := c.List(ctx, "users2")
	if list2.Err != nil {
		t.Fatal(list2.Err)
	}
	if len(list2.Entries) != 1 {
		t.Fatalf("the write is invisible: %d entries past the snap stop", len(list2.Entries))
	}
	if s := list2.Entries[0].TsSeq; !(s.Timestamp > stop.Timestamp || (s.Timestamp == stop.Timestamp && s.SeqID > stop.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after snap stop %s", s, stop)
	}
}

// TestRemoveDeltaNoStateForMissingTarget_Redis: RemoveDelta on a nonexistent
// catalog/tsSeq must be a pure no-op — a failed attempt must not
// mint a permanent removal-generation field for a name that holds nothing (a
// mistyped ops call must not grow Redis state per attempt).
func TestRemoveDeltaNoStateForMissingTarget_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)

	if removed, err := c.RemoveDelta(ctx, "no-such-catalog", "1700000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(missing) = %v, %v; want false, nil", removed, err)
	}
	if n, err := c.rdb.HExists(ctx, c.idx.Prefix()+":s", "no-such-catalog:rg").Result(); err != nil || n {
		t.Fatalf("removal generation minted for a nonexistent catalog (exists=%v err=%v)", n, err)
	}

	// A real catalog with the WRONG tsSeq must also stay state-free.
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	if removed, err := c.RemoveDelta(ctx, "users", "1600000000_1"); err != nil || removed {
		t.Fatalf("RemoveDelta(wrong tsSeq) = %v, %v; want false, nil", removed, err)
	}
	if n, _ := c.rdb.HExists(ctx, c.idx.Prefix()+":s", "users:rg").Result(); n {
		t.Fatal("removal generation minted for a wrong-tsSeq removal attempt")
	}

	// And the real removal still works end to end.
	list := c.List(ctx, "users")
	if removed, err := c.RemoveDelta(ctx, "users", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("real RemoveDelta = %v, %v; want true, nil", removed, err)
	}
}

// TestSampleEmptyCatalogCachesOnce: the sample of a still-empty catalog is a
// legitimate cacheable value — the loader must run once, not on every call.
func TestSampleEmptyCatalogCachesOnce_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)

	var runs atomic.Int32
	sampler := NewSampler("empty-ind", oneCatalog, func(context.Context, string, []*ListResult) (string, error) {
		runs.Add(1)
		return "empty-result", nil
	})

	for i := 0; i < 3; i++ {
		v, err := sampler.Sample(ctx, c, "no-such-catalog")
		if err != nil || v != "empty-result" {
			t.Fatalf("Sample #%d: v=%q err=%v", i, v, err)
		}
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("loader ran %d times for an unchanged empty catalog, want 1", n)
	}
}
