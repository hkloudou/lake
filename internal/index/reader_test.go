package index

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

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
		if l := x.List(ctx, "users"); l.Err == nil || !strings.Contains(l.Err.Error(), "invalid index entry") {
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

// TestWindowSeconds: a window is kept in whole seconds and is never shorter
// than the one asked for.
func TestWindowSeconds(t *testing.T) {
	for window, want := range map[time.Duration]int64{
		time.Second:                                1,
		time.Second + 1:                            2,
		1900 * time.Millisecond:                    2,
		2 * time.Second:                            2,
		time.Minute:                                60,
		7 * 24 * time.Hour:                         604800,
		7*24*time.Hour + time.Nanosecond:           604801,
		time.Duration(math.MaxInt64):               9223372037,
		time.Duration(math.MaxInt64) - time.Second: 9223372036,
		9223372036 * time.Second:                   9223372036,
	} {
		if got := windowSeconds(window); got != want {
			t.Errorf("windowSeconds(%v) = %d, want %d", window, got, want)
		}
	}
}

// TestIterateSnapsStopsWhenItsContextIsDone: once the context is done the
// walk ends with its error, and fn is not called for the catalogs that are
// left in the batch — where each call would only fail the same way.
func TestIterateSnapsStopsWhenItsContextIsDone(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	for i := 0; i < 20; i++ {
		catalog := fmt.Sprintf("c%02d", i)
		stop := TimeSeqID{Timestamp: 1700000000, SeqID: int64(i + 1)}
		record(t, x, catalog, stop, snapURI(catalog, stop))
	}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := x.IterateSnaps(ctx, func(string, SnapInfo) bool {
		if calls++; calls == 3 {
			cancel()
		}
		return true
	})
	if !errors.Is(err, context.Canceled) || calls != 3 {
		t.Fatalf("IterateSnaps = %v after %d calls; want context.Canceled after 3", err, calls)
	}
}
