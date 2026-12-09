package lake

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/hkloudou/lake/v3/internal/objkey"
)

// The removal generation is the one barrier between RemoveDelta and derived
// state: every snapshot save and every memo entry carries the generation of
// the listing it was computed from, and is refused (AddSnap) or ignored
// (a version mismatch) once the catalog's generation has moved. These tests pin that
// contract end to end against Redis.

// TestSampleRecomputesAfterRemoval_Redis: a sample computed before a
// RemoveDelta is not served after it — the removal moved the generation, so
// the entry's version no longer matches.
func TestSampleRecomputesAfterRemoval_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"b":2}`)

	var runs atomic.Int64
	sampler := NewSampler("views", oneCatalog,
		func(context.Context, string, []*ListResult) (int, error) { return int(runs.Add(1)), nil })
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 1 {
		t.Fatalf("first Sample: v=%d err=%v, want 1/nil", v, err)
	}

	// Removing the OLDER delta leaves the newest tsSeq unchanged; only the
	// generation tells the two states apart.
	pre := c.List(ctx, "users")
	if pre.Err != nil || len(pre.Entries) != 2 {
		t.Fatalf("List: err=%v entries=%d", pre.Err, len(pre.Entries))
	}
	if removed, err := c.RemoveDelta(ctx, "users", pre.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if pre.RemoveGen() != "0" || c.List(ctx, "users").RemoveGen() != "1" {
		t.Fatalf("RemoveGen() must move from \"0\" to \"1\" across the removal")
	}

	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 2 {
		t.Fatalf("Sample after removal: v=%d err=%v, want 2/nil (recompute)", v, err)
	}
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 2 {
		t.Fatalf("second Sample after removal: v=%d err=%v, want cached 2/nil", v, err)
	}
}

// TestSampleForeignEntryRejected_Redis: whatever sits in the memo field — an
// entry for another version, or something that is not an entry at all — is
// recomputed over, never served.
func TestSampleForeignEntryRejected_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)

	for name, planted := range map[string]string{
		"other version": `{"v":"users@1_1#0","d":111}`,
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
// that listed the since-removed delta must not land; one from a
// post-removal read lands normally.
func TestRemoveDeltaBlocksStaleSnapshot_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"secret":true}`)

	list := c.List(ctx, "users")
	stop := list.Entries[0].TsSeq
	if removed, err := c.RemoveDelta(ctx, "users", stop.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if _, err := c.saveSnapshot(ctx, "users", stop, list.removeGen, []byte(`{"secret":true}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	if snap, _ := c.idx.GetLatestSnap(ctx, "users"); snap != nil {
		t.Fatalf("stale snapshot resurrected the removed delta: %+v", snap)
	}

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"clean":true}`)
	list = c.List(ctx, "users")
	if _, err := c.saveSnapshot(ctx, "users", list.Entries[0].TsSeq, list.removeGen, []byte(`{"clean":true}`)); err != nil {
		t.Fatalf("fresh saveSnapshot: %v", err)
	}
	snap, err := c.idx.GetLatestSnap(ctx, "users")
	if err != nil || snap == nil || snap.StopTsSeq != list.Entries[0].TsSeq {
		t.Fatalf("fresh snapshot missing or at wrong stop: snap=%+v err=%v", snap, err)
	}
}

// TestRemoveDeltaSnapshotPathIsolation_Redis: removing a non-latest delta
// leaves the stop unchanged, so stale and fresh generations save snapshots
// for the SAME stop. The stale Put must not overwrite the object the
// published pointer references, even when it finishes last.
func TestRemoveDeltaSnapshotPathIsolation_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"b":2}`)

	preList := c.List(ctx, "users")
	if removed, err := c.RemoveDelta(ctx, "users", preList.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	postList := c.List(ctx, "users")
	stop := postList.Entries[0].TsSeq
	if preList.Entries[1].TsSeq != stop {
		t.Fatal("test setup: stops must be identical across the removal")
	}

	freshURI, err := c.saveSnapshot(ctx, "users", stop, postList.removeGen, []byte(`{"fresh":true}`))
	if err != nil {
		t.Fatalf("fresh saveSnapshot: %v", err)
	}
	staleURI, err := c.saveSnapshot(ctx, "users", stop, preList.removeGen, []byte(`{"stale":true}`))
	if err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	if staleURI == freshURI {
		t.Fatalf("generations share an object path: %s", freshURI)
	}
	snap, err := c.idx.GetLatestSnap(ctx, "users")
	if err != nil || snap == nil || snap.URI != freshURI {
		t.Fatalf("pointer = %+v (err=%v), want the fresh generation's %s", snap, err, freshURI)
	}
	_, _, path, _ := objkey.ParseURI(snap.URI)
	if data, _ := store.Bucket("snaps").Get(ctx, "users", path); string(data) != `{"fresh":true}` {
		t.Fatalf("pointer object overwritten by the stale generation: %s", data)
	}
}
