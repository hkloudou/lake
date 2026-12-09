package lake

import (
	"context"
	"testing"
)

// TestDeleteCatalog_Redis pins the delete contract: index state is gone, a
// cached sample from before the delete is not served (its version no longer
// matches, and it is recomputed), a snapshot computed before the delete
// cannot land after it, and the catalog is immediately writable again from
// empty.
func TestDeleteCatalog_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	write := func(body string) { writeDelta(t, c, store, "users", "/", MergeTypeReplace, body) }

	if existed, err := c.DeleteCatalog(ctx, "users"); err != nil || existed {
		t.Fatalf("delete of a missing catalog: existed=%v err=%v, want false/nil", existed, err)
	}

	write(`{"a":1}`)
	if _, err := ReadString(ctx, c.List(ctx, "users")); err != nil {
		t.Fatal(err)
	}
	runs := 0
	// Exist, not len(Entries): the read above may already have snapshotted
	// the catalog, which empties Entries without changing what exists.
	sampler := NewSampler("cnt", oneCatalog, func(_ context.Context, _ string, in []*ListResult) (int, error) {
		runs++
		if in[0].Exist() {
			return 1, nil
		}
		return 0, nil
	})
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 1 {
		t.Fatalf("sample = %d/%v, want 1", v, err)
	}
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "users"); return s != nil }) {
		t.Fatal("snapshot not persisted")
	}

	// A read listed before the delete; its snapshot save arrives after.
	stale := c.List(ctx, "users")
	write(`{"a":2}`)
	stale2 := c.List(ctx, "users")

	if existed, err := c.DeleteCatalog(ctx, "users"); err != nil || !existed {
		t.Fatalf("DeleteCatalog: existed=%v err=%v, want true/nil", existed, err)
	}
	if _, err := c.saveSnapshot(ctx, "users", stale2.Entries[len(stale2.Entries)-1].TsSeq, []byte(`{"a":2}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	_ = stale

	list := c.List(ctx, "users")
	if list.Err != nil || list.Exist() {
		t.Fatalf("after delete: err=%v exist=%v, want empty", list.Err, list.Exist())
	}
	if got, _ := ReadString(ctx, list); got != "{}" {
		t.Fatalf("read after delete = %q, want {}", got)
	}
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 0 || runs != 2 {
		t.Fatalf("sample after delete = %d/%v (runs=%d), want 0 recomputed", v, err, runs)
	}

	// Writable again from empty, and the stale snapshot still cannot land:
	// the new write has a tsSeq of its own, later than any from before.
	write(`{"b":3}`)
	if _, err := c.saveSnapshot(ctx, "users", stale2.Entries[len(stale2.Entries)-1].TsSeq, []byte(`{"a":2}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	again := c.List(ctx, "users")
	if again.Err != nil || again.LatestSnap != nil || len(again.Entries) != 1 || again.Entries[0].TsSeq.Score() <= stale2.LastUpdated() {
		t.Fatalf("after re-write: %+v; want one write later than %v and no snapshot", again, stale2.LastUpdated())
	}
	if got, err := ReadString(ctx, again); err != nil || got != `{"b":3}` {
		t.Fatalf("read after re-write = %q/%v", got, err)
	}
}
