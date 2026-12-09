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

// TestSnapRoundTrip: AddSnap records a snapshot as a member of the catalog's
// own zset, "<prefix>:s:<catalog>", holding the JSON array [stopTsSeq, uri]
// and scored by the stop; GetLatestSnap reads it back.
func TestSnapRoundTrip(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	stop := TimeSeqID{Timestamp: 1700000100, SeqID: 500}
	uri := "oss://my-bucket/acme/users/1700000100_500.snap"

	if err := x.AddSnap(ctx, "acme/users", stop, uri, ""); err != nil {
		t.Fatalf("AddSnap: %v", err)
	}

	want, _ := EncodeSnapValue(stop, uri)
	recs, err := rdb.ZRangeWithScores(ctx, prefix+":s:acme/users", 0, -1).Result()
	if err != nil || len(recs) != 1 || recs[0].Member != want || recs[0].Score != stop.Score() {
		t.Fatalf("records = %+v, %v; want the one member %q at score %v", recs, err, want, stop.Score())
	}

	got, err := x.GetLatestSnap(ctx, "acme/users")
	if err != nil || got == nil {
		t.Fatalf("GetLatestSnap = %+v, %v", got, err)
	}
	if got.StopTsSeq != stop || got.URI != uri || got.Score() != stop.Score() {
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
	older := TimeSeqID{Timestamp: 1700000100, SeqID: 500}
	newer := TimeSeqID{Timestamp: 1700000200, SeqID: 1}
	newest := TimeSeqID{Timestamp: 1700000200, SeqID: 2}
	uri := func(stop TimeSeqID) string { return "oss://b/users/" + stop.String() + ".snap" }
	live := func() TimeSeqID {
		t.Helper()
		got, err := x.GetLatestSnap(ctx, "users")
		if err != nil || got == nil {
			t.Fatalf("GetLatestSnap = %+v, %v", got, err)
		}
		if l := x.List(ctx, "users"); l.Err != nil || l.Snap == nil || *l.Snap != *got {
			t.Fatalf("List sees the snapshot %+v (%v), GetLatestSnap %+v", l.Snap, l.Err, got)
		}
		return got.StopTsSeq
	}

	for _, step := range []struct{ add, wantLive TimeSeqID }{
		{newer, newer},
		{older, newer}, // lands late: recorded, not live
		{newer, newer}, // the same snapshot again
		{newest, newest},
	} {
		if err := x.AddSnap(ctx, "users", step.add, uri(step.add), ""); err != nil {
			t.Fatalf("AddSnap %v: %v", step.add, err)
		}
		if got := live(); got != step.wantLive {
			t.Fatalf("after adding %v the live stop is %v, want %v", step.add, got, step.wantLive)
		}
	}
	members, err := rdb.ZRange(ctx, x.snapKey("users"), 0, -1).Result()
	if err != nil || len(members) != 3 {
		t.Fatalf("records = %v, %v; want the three snapshots, oldest first", members, err)
	}
	for i, stop := range []TimeSeqID{older, newer, newest} {
		if want, _ := EncodeSnapValue(stop, uri(stop)); members[i] != want {
			t.Errorf("record %d = %s, want %s", i, members[i], want)
		}
	}

	// A value the Go reader would reject is never recorded.
	for _, bad := range []string{"users/1700000300_0.snap", ""} {
		if err := luaAddSnap.Run(ctx, rdb, []string{x.snapKey("users"), x.genKey("users")}, bad, "0").Err(); err == nil {
			t.Errorf("an undecodable snap value %q was accepted", bad)
		}
	}
	if n := rdb.ZCard(ctx, x.snapKey("users")).Val(); n != 3 {
		t.Fatalf("%d records after the refused values, want 3", n)
	}
}

// TestSnapScoresLikeTheDeltaItStopsAt: a snapshot stops at a delta, and the
// read lists the deltas strictly after the snapshot's score. The two scores
// are computed by the same Lua expression and must be the same number to the
// last bit: a snapshot scored a hair lower would have the read apply its
// last delta twice. Checked at the largest seq of a second, where a score
// has the most digits.
func TestSnapScoresLikeTheDeltaItStopsAt(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	// The allocator continues from the last pair it issued.
	if err := rdb.Set(ctx, x.allocKey("users"), "8589934590_999998", 0).Err(); err != nil {
		t.Fatal(err)
	}
	stop, err := x.Notify(ctx, "users", "/", MergeTypeReplace, "oss://b/users/a.dat")
	if err != nil || stop != (TimeSeqID{Timestamp: 8589934590, SeqID: 999999}) {
		t.Fatalf("Notify = %v, %v; want 8589934590_999999", stop, err)
	}
	if err := x.AddSnap(ctx, "users", stop, "oss://b/users/"+stop.String()+".snap", ""); err != nil {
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
	next, err := x.Notify(ctx, "users", "/", MergeTypeReplace, "oss://b/users/b.dat")
	if err != nil {
		t.Fatal(err)
	}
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
			if err := x.AddSnap(ctx, catalog, s, "oss://b/"+catalog+"/"+s.String()+".snap", ""); err != nil {
				t.Fatalf("AddSnap %s: %v", catalog, err)
			}
		}
	}
	// Other keys of the same catalogs are not snapshots.
	if _, err := x.Notify(ctx, "users", "/", MergeTypeReplace, "oss://b/users/a.dat"); err != nil {
		t.Fatal(err)
	}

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
		if got.StopTsSeq != want || got.URI != "oss://b/"+catalog+"/"+want.String()+".snap" {
			t.Errorf("catalog %q: got %+v, want the live snapshot at %v", catalog, got, want)
		}
	}
}

// TestGetLatestSnapMissingReturnsNilNil covers the "no snap yet" path.
func TestGetLatestSnapMissingReturnsNilNil(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	got, err := x.GetLatestSnap(ctx, "never-written")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil SnapInfo, got %+v", got)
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
		if err := x.AddSnap(ctx, cat, ts, "oss://b/"+ts.String()+".snap", ""); err != nil {
			t.Fatalf("AddSnap %s: %v", cat, err)
		}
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

// TestDeleteCatalogDropsItsSnapshots: DeleteCatalog removes the delta log,
// every snapshot record and the allocator, and moves the removal generation
// on, so a snapshot computed before it cannot come back. A catalog with no
// state is left alone, generation included.
func TestDeleteCatalogDropsItsSnapshots(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	if deleted, err := x.DeleteCatalog(ctx, "nobody"); err != nil || deleted {
		t.Fatalf("DeleteCatalog of nothing = %v, %v", deleted, err)
	}
	if n := rdb.Exists(ctx, x.genKey("nobody")).Val(); n != 0 {
		t.Fatal("a removal generation was minted for a catalog that holds nothing")
	}

	stop, err := x.Notify(ctx, "users", "/", MergeTypeReplace, "oss://b/users/a.dat")
	if err != nil {
		t.Fatal(err)
	}
	before := x.List(ctx, "users")
	if err := x.AddSnap(ctx, "users", stop, "oss://b/users/"+stop.String()+".snap", before.RemoveGen); err != nil {
		t.Fatal(err)
	}
	if deleted, err := x.DeleteCatalog(ctx, "users"); err != nil || !deleted {
		t.Fatalf("DeleteCatalog = %v, %v", deleted, err)
	}
	if n := rdb.Exists(ctx, x.deltaKey("users"), x.snapKey("users"), x.allocKey("users")).Val(); n != 0 {
		t.Fatalf("%d of the catalog's keys are left", n)
	}
	// The read that listed before the delete saves its snapshot now.
	if err := x.AddSnap(ctx, "users", stop, "oss://b/users/"+stop.String()+".snap", before.RemoveGen); err != nil {
		t.Fatal(err)
	}
	if l := x.List(ctx, "users"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 0 || l.RemoveGen != "1" {
		t.Fatalf("after the delete: %+v; want an empty catalog at generation 1", l)
	}
}
