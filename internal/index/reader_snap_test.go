package index

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// indexTestRedis returns a real Redis client (db 13 — index data, not cache)
// and a unique key prefix, or skips when Redis is unreachable. Shared by every
// index Redis test (snapshots, notify). It never flushes the DB: cleanup
// deletes only this test's "<prefix>:*" keys, so any other data is untouched.
// The address defaults to 127.0.0.1:6379; LAKE_TEST_REDIS_ADDR overrides it
// (same variable the root package's helper honours).
func indexTestRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	addr := os.Getenv("LAKE_TEST_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	// MaxRetries -1 / DialerRetries 1: fail the skip probe fast when Redis is
	// absent instead of burning the ping context in go-redis retry loops.
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: 13, DialTimeout: 200 * time.Millisecond, MaxRetries: -1, DialerRetries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not reachable, skipping integration test: %v", err)
	}
	prefix := fmt.Sprintf("laketest_%d_%s", os.Getpid(), strings.ReplaceAll(t.Name(), "/", "_"))
	t.Cleanup(func() {
		c := context.Background()
		var cursor uint64
		for {
			keys, next, err := rdb.Scan(c, cursor, prefix+":*", 256).Result()
			if err != nil {
				break
			}
			if len(keys) > 0 {
				rdb.Del(c, keys...)
			}
			if next == 0 {
				break
			}
			cursor = next
		}
		_ = rdb.Close()
	})
	return rdb, prefix
}

// liveSnap is the catalog's live snapshot as a read sees it: what List
// returns with the deltas.
func liveSnap(ctx context.Context, x *Index, catalog string) (*SnapInfo, error) {
	l := x.List(ctx, catalog)
	return l.Snap, l.Err
}

// record puts a snapshot record straight into the catalog's zset, as AddSnap
// writes it and without AddSnap's condition, for tests that are about
// reading records.
func record(t *testing.T, x *Index, catalog string, stop TimeSeqID, uri string) {
	t.Helper()
	if err := x.rdb.ZAdd(context.Background(), x.snapKey(catalog), redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
		t.Fatal(err)
	}
}

// write commits one delta and returns its tsSeq.
func write(t *testing.T, x *Index, catalog string, n int) TimeSeqID {
	t.Helper()
	id, err := x.Notify(context.Background(), catalog, "/", MergeTypeReplace, fmt.Sprintf("oss://b/%s/%032x.dat", catalog, n))
	if err != nil {
		t.Fatalf("Notify: %v", err)
	}
	return id
}

func snapURI(catalog string, stop TimeSeqID) string {
	return "oss://b/" + catalog + "/" + stop.String() + ".snap"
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

	// A stop that is not a tsSeq is refused.
	for _, bad := range []string{"1700000300_0", "1700000300", ""} {
		if err := luaAddSnap.Run(ctx, rdb, []string{x.snapKey("users"), x.deltaKey("users")}, "oss://b/users/x.snap", bad).Err(); err == nil {
			t.Errorf("a snapshot with the stop %q was accepted", bad)
		}
	}
	if n := rdb.ZCard(ctx, x.snapKey("users")).Val(); n != 3 {
		t.Fatalf("%d records after the refused stops, want 3", n)
	}
}

// TestARecordThatIsNotAURIFailsTheRead: a snapshot record is a URI. One that
// is not — the [tsSeq, uri] array an earlier version stored, say — makes
// the read of its catalog fail with an error that names it. It is not taken
// for "no snapshot", which would replay a log that may have been trimmed,
// and nothing replaces it: a snapshot is saved only after a read succeeded.
// Removing the record is the repair.
func TestARecordThatIsNotAURIFailsTheRead(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	stop := write(t, x, "users", 1)
	old := `["` + stop.String() + `","` + snapURI("users", stop) + `"]`
	if err := rdb.ZAdd(ctx, x.snapKey("users"), redis.Z{Score: stop.Score(), Member: old}).Err(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if l := x.List(ctx, "users"); l.Err == nil || !strings.Contains(l.Err.Error(), "invalid snap record") {
			t.Fatalf("List = %+v; want the record reported as invalid", l)
		}
	}
	if _, err := x.DeadSnaps(ctx, "users", 1, 24*time.Hour, 0, 10); err == nil {
		t.Fatal("a Collect over the invalid record reported no error")
	}
	if members := rdb.ZRange(ctx, x.snapKey("users"), 0, -1).Val(); len(members) != 1 || members[0] != old {
		t.Fatalf("records = %v; the invalid one must be left as it is", members)
	}

	rdb.ZRem(ctx, x.snapKey("users"), old)
	if l := x.List(ctx, "users"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 1 {
		t.Fatalf("List after removing the record = %+v; want the log from its start", l)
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

// TestIterateSnapsBatchBackup is the headline use-case test: IterateSnaps
// yields every catalog's live snapshot — and only the live one of a catalog
// that has several — so backup tooling can enumerate the full set of live
// snap objects without listing a bucket. Catalog names with "/" come back
// whole.
func TestIterateSnapsBatchBackup(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	stops := map[string]TimeSeqID{
		"users":           {1700000100, 500},
		"acme/c42/orders": {1700000110, 999},
		"acme/.common":    {1700000050, 7},
	}

	for catalog, stop := range stops {
		older := TimeSeqID{Timestamp: stop.Timestamp - 60, SeqID: 1}
		for _, s := range []TimeSeqID{stop, older} {
			record(t, x, catalog, s, snapURI(catalog, s))
		}
	}
	// Other keys of the same catalogs are not snapshots.
	write(t, x, "users", 1)

	all := make(map[string]SnapInfo)
	if err := x.IterateSnaps(ctx, func(catalog string, snap SnapInfo) bool {
		all[catalog] = snap
		return true
	}); err != nil {
		t.Fatalf("IterateSnaps: %v", err)
	}
	if got := len(all); got != len(stops) {
		t.Fatalf("IterateSnaps yielded %v, want the %d catalogs", all, len(stops))
	}
	for catalog, want := range stops {
		got, ok := all[catalog]
		if !ok {
			t.Errorf("missing catalog %q from IterateSnaps", catalog)
			continue
		}
		if got.StopTsSeq != want || got.URI != snapURI(catalog, want) {
			t.Errorf("catalog %q: got %+v, want the live snapshot at %v", catalog, got, want)
		}
	}
}

// TestListOfACatalogThatHasNothing covers the "no snapshot, no write" path.
func TestListOfACatalogThatHasNothing(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	if l := x.List(context.Background(), "never-written"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want nothing and no error", l)
	}
}

// TestIterateSnapsEarlyStop confirms IterateSnaps honours fn returning
// false (caller stops iteration mid-stream) without going through every
// catalog — the property backup tools rely on for budgeted scans.
func TestIterateSnapsEarlyStop(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	for i := 0; i < 50; i++ {
		cat := fmt.Sprintf("c%02d", i)
		ts := TimeSeqID{Timestamp: 1700000000 + int64(i), SeqID: 1}
		record(t, x, cat, ts, snapURI(cat, ts))
	}

	var seen int
	err := x.IterateSnaps(ctx, func(string, SnapInfo) bool {
		seen++
		return seen < 3 // request stop after the 3rd item
	})
	if err != nil {
		t.Fatalf("IterateSnaps: %v", err)
	}
	if seen != 3 {
		t.Fatalf("early-stop: callback ran %d times, want 3", seen)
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
