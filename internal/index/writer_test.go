package index

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNotifyScoreConsistency pins the Lua↔Go contract: the notify
// script stores the uri as the member, untouched, at the score
// ts + seq/1e6, and TimeSeqIDOfScore takes the tsSeq back out of it. Only a
// real Redis catches a drift between the two.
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

// TestNotifyCommitsAHandleOnce: notifying a write again finds its entry in
// the log and returns the tsSeq it has, without appending and without a
// record of its own anywhere else — whatever was written in between, and
// whether or not a snapshot has absorbed it since. What makes two calls the
// same write is the uri. Once the entry is gone from the log, the same call
// is a new write.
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

	// A snapshot absorbs both; the entries stay in the log until a Collect.
	if err := x.AddSnap(ctx, "users", b, "oss://bucket/users/"+b.String()+".snap"); err != nil {
		t.Fatal(err)
	}
	if again := notify("oss://bucket/users/a.dat"); again != a || entries() != 2 {
		t.Fatalf("the repeat after a snapshot got %v with %d entries; want the original %v and still 2", again, entries(), a)
	}
	if l := x.List(ctx, "users"); l.Err != nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want nothing past the snapshot", l)
	}

	// The index holds the log, the snapshots and the allocator: nothing else.
	keys, _ := rdb.Keys(ctx, prefix+":*").Result()
	slices.Sort(keys)
	if want := []string{x.deltaKey("users"), x.snapKey("users"), x.allocKey("users")}; !slices.Equal(keys, want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}

	// Removed from the log, the handle commits again, as the newest write.
	if removed, err := x.RemoveDelta(ctx, "users", a); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	if again := notify("oss://bucket/users/a.dat"); again.Score() <= b.Score() || entries() != 2 {
		t.Fatalf("the repeat after the removal got %v with %d entries; want a new write after %v", again, entries(), b)
	}
}

// TestSnapRoundTrip: AddSnap records a snapshot as a member of the catalog's
// own zset, "<prefix>:s:<catalog>": the member is the URI and nothing else,
// the score is the stop. A List reads it back as the live snapshot, with the
// stop taken from the score.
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

// TestSnapLiveIsTheHighestStop: every snapshot saved is recorded, and the
// live one is the record with the highest stop. Saves are asynchronous and
// race across processes, so one computed at an OLDER stop may land late: it
// is recorded, which is what lets a Collect find its object, and it never
// becomes the snapshot reads use. Saving the same snapshot twice records it
// once.
func TestSnapLiveIsTheHighestStop(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	older, newer, newest := write(t, x, "users", 1), write(t, x, "users", 2), write(t, x, "users", 3)

	for _, step := range []struct{ add, wantLive TimeSeqID }{
		{newer, newer},
		{older, newer}, // lands late: recorded, not live
		{newer, newer}, // the same snapshot again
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

// TestAddSnapNeedsTheDeltaItStopsAt: a snapshot is saved some time after the
// read that computed it, and is recorded only if the write it stops at is
// still in the catalog's log. That one condition keeps three things from
// coming back through a late save: a write that was removed, a catalog that
// was deleted, and the old content of a catalog that was deleted and written
// again.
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

	// A stop no write of the catalog has.
	add(TimeSeqID{Timestamp: second.Timestamp + 3600, SeqID: 1})
	if recorded() != 0 {
		t.Fatal("a snapshot that stops at no write of the catalog was recorded")
	}

	// A read lists both writes; the newest is removed before its save lands.
	if removed, err := x.RemoveDelta(ctx, "users", second); err != nil || !removed {
		t.Fatalf("RemoveDelta = %v, %v", removed, err)
	}
	add(second)
	if snap, _ := liveSnap(ctx, x, "users"); snap != nil {
		t.Fatalf("a snapshot holding the removed write was recorded: %+v", snap)
	}
	// A read after the removal stops at the first write.
	add(first)
	if snap, err := liveSnap(ctx, x, "users"); err != nil || snap == nil || snap.StopTsSeq != first {
		t.Fatalf("the live snapshot = %+v, %v; want the one at %v", snap, err, first)
	}

	// The catalog is deleted; the save of a read from before lands after.
	if deleted, err := x.DeleteCatalog(ctx, "users"); err != nil || !deleted {
		t.Fatalf("DeleteCatalog = %v, %v", deleted, err)
	}
	add(first)
	if recorded() != 0 {
		t.Fatal("a snapshot of the deleted catalog was recorded")
	}

	// Written again, the catalog has no write at any stop it had before.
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

// TestSnapScoresLikeTheDeltaItStopsAt: a snapshot stops at a delta, and the
// read lists the deltas strictly after the snapshot's score. The two scores
// are computed by the same Lua expression and must be the same number to the
// last bit: a snapshot scored a hair lower would have the read apply its
// last delta twice, and AddSnap would not find the delta it stops at.
// Checked at the largest seq of a second, where a score has the most digits.
func TestSnapScoresLikeTheDeltaItStopsAt(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	// The allocator continues from the last pair it issued.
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

// TestRemoveDelta pins the surgical-removal contract against live Redis:
// exactly the entry with the given tsSeq goes away, neighbours at other
// scores survive, and a second call (or a bogus tsSeq) removes nothing.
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

	// Nonexistent tsSeq → false, nothing touched.
	removed, err := x.RemoveDelta(ctx, catalog, TimeSeqID{Timestamp: stops[0].Timestamp + 1000, SeqID: 1})
	if err != nil || removed {
		t.Fatalf("bogus tsSeq: removed=%v err=%v, want false/nil", removed, err)
	}

	// Remove the middle entry.
	removed, err = x.RemoveDelta(ctx, catalog, stops[1])
	if err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v, want true/nil", removed, err)
	}
	// Second call: already gone.
	removed, err = x.RemoveDelta(ctx, catalog, stops[1])
	if err != nil || removed {
		t.Fatalf("second RemoveDelta: removed=%v err=%v, want false/nil", removed, err)
	}

	// Neighbours survive, in order.
	rr := x.List(ctx, catalog)
	if rr.Err != nil {
		t.Fatalf("List: %v", rr.Err)
	}
	if len(rr.Deltas) != 2 || rr.Deltas[0].TsSeq != stops[0] || rr.Deltas[1].TsSeq != stops[2] {
		t.Fatalf("survivors = %+v, want [%v %v]", rr.Deltas, stops[0], stops[2])
	}
}

// TestDeleteCatalog: DeleteCatalog removes the delta log and every snapshot
// record, and nothing of a catalog that holds nothing. The tsSeq allocator
// stays, so that the catalog written again never repeats a tsSeq.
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
