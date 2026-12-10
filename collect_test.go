package lake

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/mem"
	"github.com/redis/go-redis/v9"
)

// history builds a catalog's past at chosen times, which real writes cannot
// do: every real write is stamped "now". Bodies go into the store and
// entries into the index exactly where WriteNotify and a snapshot save
// would have put them.
type history struct {
	t     *testing.T
	c     *Client
	store *mem.Store
	now   int64
	n     int
}

func newHistory(t *testing.T, c *Client, store *mem.Store) *history {
	return &history{t: t, c: c, store: store, now: time.Now().Unix()}
}

// delta commits `{"k<n>":<n>}` as a merge patch to the catalog root, at
// `ago` before now, and returns its URI.
func (h *history) delta(catalog, bucket string, ago time.Duration) string {
	h.t.Helper()
	h.n++
	ctx := context.Background()
	id := TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: int64(h.n)}
	path := objkey.DeltaPath(catalog, fmt.Sprintf("%032x", h.n))
	if err := putDelta(h.store, bucket, path, "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, h.n, h.n)); err != nil {
		h.t.Fatal(err)
	}
	uri := objkey.BuildURI("mem", bucket, path)
	if err := h.c.rdb.ZAdd(ctx, h.c.idx.Prefix()+":d:"+catalog, redis.Z{Score: id.Score(), Member: uri}).Err(); err != nil {
		h.t.Fatal(err)
	}
	return uri
}

// snap stores a snapshot object holding doc, with its stop at `ago` before
// now, and returns its URI. With record it is also put into the index where
// a save records it; the recorded snapshot with the latest stop is the live
// one.
func (h *history) snap(catalog string, ago time.Duration, seq int64, doc string, record bool) string {
	h.t.Helper()
	ctx := context.Background()
	stop := TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: seq}
	path := objkey.SnapPath(catalog, stop.String())
	if err := h.store.Bucket("snaps").Put(ctx, path, []byte(doc)); err != nil {
		h.t.Fatal(err)
	}
	uri := objkey.BuildURI("mem", "snaps", path)
	if record {
		if err := h.c.rdb.ZAdd(ctx, h.c.idx.Prefix()+":s:"+catalog, redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
			h.t.Fatal(err)
		}
	}
	return uri
}

func exists(store *mem.Store, uri string) bool {
	_, bucket, path, _ := objkey.ParseURI(uri)
	_, err := store.Bucket(bucket).Get(context.Background(), path)
	return err == nil
}

// snapshots returns the URIs of the catalog's snapshot records, oldest first.
func snapshots(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := c.rdb.ZRange(context.Background(), c.idx.Prefix()+":s:"+catalog, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

// indexed returns the URIs of the catalog's delta entries, oldest first.
func indexed(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := c.rdb.ZRange(context.Background(), c.idx.Prefix()+":d:"+catalog, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

const day = 24 * time.Hour

// TestCollect_Redis is the rule end to end, with two snapshots and one day
// kept. The deltas and snapshots that are older than a day and lie before
// the second-newest snapshot are listed and then deleted — objects and index
// entries — and nothing else is: not an absorbed delta or a superseded
// snapshot from the last day, not the two newest snapshots, not a write
// after them, nothing of the catalog one level down, and no file that the
// index has no record of.
func TestCollect_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	const catalog = "acme/.common/orders"
	keep := Keep{Snaps: 2, Window: day}

	dead1 := h.delta(catalog, "data", 3*day)
	dead2 := h.delta(catalog, "data2", 2*day) // a second bucket: every entry names its own
	recent := h.delta(catalog, "data", 20*time.Hour)
	newest := h.delta(catalog, "data", 10*time.Hour)
	// Recorded out of order, as late saves are: the latest stop is live.
	live := h.snap(catalog, 10*time.Hour, 4, `{"k1":1,"k2":2,"k3":3,"k4":4}`, true)
	deadSnap2 := h.snap(catalog, 2*day, 2, `{"k1":1,"k2":2}`, true)
	deadSnap1 := h.snap(catalog, 3*day, 1, `{"k1":1}`, true)
	recentSnap := h.snap(catalog, 20*time.Hour, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	// Old files with no record: Collect goes by the index, not by the bucket.
	strayOld := h.snap(catalog, 4*day, 9, `{}`, false)
	strayBody := objkey.BuildURI("mem", "data", objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"))
	if err := store.Bucket("data").Put(ctx, objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	after := writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, `{"fresh":true}`).URI

	// One level down: old enough to be dead there, but not this catalog's.
	nestedDelta := h.delta(catalog+"/items", "data", 5*day)
	nestedSnap := h.snap(catalog+"/items", 5*day, 5, `{"k5":5}`, true)

	const want = `{"k1":1,"k2":2,"k3":3,"k4":4,"fresh":true}`
	read := func() string {
		t.Helper()
		got, err := ReadString(ctx, c.List(ctx, catalog))
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return got
	}
	if got := read(); got != want {
		t.Fatalf("before: read = %s, want %s", got, want)
	}
	// That read saves a new snapshot, which stops at the fresh write. It and
	// the one planted ten hours back are now the two newest.
	waitFor(func() bool { s, _ := liveSnap(ctx, c, catalog); return s != nil && s.URI != live })
	newLive, _ := liveSnap(ctx, c, catalog)

	list, err := c.Collectable(ctx, catalog, keep)
	if err != nil {
		t.Fatal(err)
	}
	// The second-newest snapshot is ten hours old, so it is the day that
	// sets the cut: a day before now, by the clock of Redis.
	if list.Snap == nil || list.Snap.URI != newLive.URI || list.Cut < h.now-86400 || list.Cut > time.Now().Unix()-86400 {
		t.Fatalf("Collectable = %+v, want the live snapshot %s and a cut one day back from now", list, newLive.URI)
	}
	var deltas, snaps []string
	for _, d := range list.Deltas {
		deltas = append(deltas, d.URI)
	}
	for _, s := range list.Snaps {
		snaps = append(snaps, s.URI)
	}
	if !slices.Equal(deltas, []string{dead1, dead2}) || !slices.Equal(snaps, []string{deadSnap1, deadSnap2}) {
		t.Fatalf("listed deltas %v and snaps %v;\nwant deltas %v and snaps %v", deltas, snaps, []string{dead1, dead2}, []string{deadSnap1, deadSnap2})
	}
	if !exists(store, dead1) || !exists(store, deadSnap1) || len(indexed(t, c, catalog)) != 5 || len(snapshots(t, c, catalog)) != 5 {
		t.Fatal("Collectable deleted something")
	}

	var events []map[string]any
	c.Use(func(cat, event string, attrs map[string]any) {
		if event == "Collect" && cat == catalog {
			events = append(events, attrs)
		}
	})
	res, err := c.Collect(ctx, catalog, keep)
	if err != nil || res != (Collected{Deltas: 2, Snaps: 2}) {
		t.Fatalf("Collect = %+v, %v; want 2 deltas and 2 snapshots", res, err)
	}
	if len(events) != 1 || events[0]["deltas"] != 2 || events[0]["snaps"] != 2 || events[0]["failed"] != 0 {
		t.Errorf("Collect events = %v", events)
	}
	for _, uri := range []string{dead1, dead2, deadSnap1, deadSnap2} {
		if exists(store, uri) {
			t.Errorf("%s is still in storage", uri)
		}
	}
	for _, uri := range []string{recent, newest, recentSnap, live, newLive.URI, after, nestedDelta, nestedSnap, strayOld, strayBody} {
		if !exists(store, uri) {
			t.Errorf("%s was deleted", uri)
		}
	}
	if got, want := indexed(t, c, catalog), []string{recent, newest, after}; !slices.Equal(got, want) {
		t.Errorf("index after Collect = %v, want %v", got, want)
	}
	if got, want := snapshots(t, c, catalog), []string{recentSnap, live, newLive.URI}; !slices.Equal(got, want) {
		t.Errorf("snapshot records after Collect = %v, want %v", got, want)
	}
	if got := indexed(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedDelta}) {
		t.Errorf("the index of the catalog below = %v", got)
	}
	if got := snapshots(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedSnap}) {
		t.Errorf("the snapshot records of the catalog below = %v", got)
	}
	if got := read(); got != want {
		t.Fatalf("after: read = %s, want %s", got, want)
	}
	if res, err := c.Collect(ctx, catalog, keep); err != nil || res != (Collected{}) {
		t.Fatalf("second Collect = %+v, %v; want nothing left to do", res, err)
	}
}

// TestCollect_KeepsTheNewestSnapshotsWhateverTheirAge: a catalog nobody has
// written for a month is far outside the days kept, and still its newest
// snapshots stay, with every delta after the oldest of them. What goes is
// what lies before that snapshot. A catalog with fewer snapshots than are to
// be kept has nothing dead.
func TestCollect_KeepsTheNewestSnapshotsWhateverTheirAge(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	d1 := h.delta("users", "data", 45*day)
	d2 := h.delta("users", "data", 35*day)
	d3 := h.delta("users", "data", 30*day+12*time.Hour)
	s1 := h.snap("users", 40*day, 1, `{"k1":1}`, true)
	s2 := h.snap("users", 31*day, 2, `{"k1":1,"k2":2}`, true)
	s3 := h.snap("users", 30*day, 3, `{"k1":1,"k2":2,"k3":3}`, true)

	dead := func(keep Keep) (cut int64, deltas, snaps []string) {
		t.Helper()
		list, err := c.Collectable(ctx, "users", keep)
		if err != nil || list.Snap == nil || list.Snap.URI != s3 {
			t.Fatalf("Collectable(%+v) = %+v, %v", keep, list, err)
		}
		for _, d := range list.Deltas {
			deltas = append(deltas, d.URI)
		}
		for _, s := range list.Snaps {
			snaps = append(snaps, s.URI)
		}
		return list.Cut, deltas, snaps
	}
	for _, tc := range []struct {
		keep   int
		cutAgo time.Duration // the stop of the oldest snapshot kept
		deltas []string
		snaps  []string
	}{
		{1, 30 * day, []string{d1, d2, d3}, []string{s1, s2}},
		{2, 31 * day, []string{d1, d2}, []string{s1}},
		{3, 40 * day, []string{d1}, nil},
	} {
		cut, deltas, snaps := dead(Keep{Snaps: tc.keep, Window: 7 * day})
		if cut != h.now-int64(tc.cutAgo/time.Second) || !slices.Equal(deltas, tc.deltas) || !slices.Equal(snaps, tc.snaps) {
			t.Errorf("keeping %d: cut %d, deltas %v, snaps %v;\nwant the cut %v back, deltas %v, snaps %v", tc.keep, cut, deltas, snaps, tc.cutAgo, tc.deltas, tc.snaps)
		}
	}
	if cut, deltas, snaps := dead(Keep{Snaps: 4, Window: 7 * day}); cut != 0 || len(deltas)+len(snaps) != 0 {
		t.Errorf("keeping 4 of 3 snapshots: cut %d, deltas %v, snaps %v; want nothing dead", cut, deltas, snaps)
	}

	// The default keeps two.
	if res, err := c.Collect(ctx, "users", Keep{}); err != nil || res != (Collected{Deltas: 2, Snaps: 1}) {
		t.Fatalf("Collect = %+v, %v; want what lies before the second-newest snapshot", res, err)
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{d3}) {
		t.Errorf("index = %v, want the delta between the two kept snapshots", got)
	}
	if got := snapshots(t, c, "users"); !slices.Equal(got, []string{s2, s3}) {
		t.Errorf("snapshot records = %v, want the two newest", got)
	}
}

// TestCollect_TheCutIsExact: the cut is a whole second, the earlier of two.
// Where the oldest kept snapshot sets it, an entry of the second before is
// dead whatever its seq and an entry of the snapshot's own second is kept.
// Where the days set it, it is that many days before now. The zero Keep is
// two snapshots and seven days.
func TestCollect_TheCutIsExact(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	// Set by the snapshot: the second-newest stops ten days back.
	h.n = 999998
	before := h.delta("bysnap", "data", 10*day+time.Second) // the second before, seq 999999
	h.n = 0
	h.delta("bysnap", "data", 10*day) // the snapshot's own second, seq 1
	h.snap("bysnap", 10*day, 5, `{}`, true)
	h.snap("bysnap", 9*day, 5, `{}`, true)

	// Set by the days: both snapshots are from today.
	h.n = 10
	old := h.delta("bydays", "data", 7*day+10*time.Second)
	h.delta("bydays", "data", 7*day-10*time.Second)
	h.snap("bydays", time.Hour, 5, `{}`, true)
	h.snap("bydays", 0, 5, `{}`, true)

	for _, keep := range []Keep{{}, {Snaps: 2, Window: 7 * day}, {Snaps: -3, Window: -time.Hour}} {
		list, err := c.Collectable(ctx, "bysnap", keep)
		if err != nil || list.Cut != h.now-10*86400 || len(list.Deltas) != 1 || list.Deltas[0].URI != before || len(list.Snaps) != 0 {
			t.Fatalf("bysnap, %+v: %+v, %v; want the cut at the second-newest snapshot and only %s dead", keep, list, err, before)
		}
		list, err = c.Collectable(ctx, "bydays", keep)
		if err != nil || list.Cut < h.now-7*86400 || list.Cut > time.Now().Unix()-7*86400 || len(list.Deltas) != 1 || list.Deltas[0].URI != old {
			t.Fatalf("bydays, %+v: %+v, %v; want the cut seven days back and only %s dead", keep, list, err, old)
		}
	}
	if list, err := c.Collectable(ctx, "bydays", Keep{Window: 8 * day}); err != nil || len(list.Deltas) != 0 {
		t.Fatalf("bydays, with eight days kept: %+v, %v; want nothing dead", list, err)
	}

	// The window is any length from a second up. Below that it is the
	// default: the zero value, a negative one, and a bare number, which Go
	// reads as nanoseconds.
	for keep, want := range map[Keep]Keep{
		{}:                                  {DefaultKeepSnaps, DefaultKeepWindow},
		{Snaps: 0, Window: -5 * day}:        {DefaultKeepSnaps, DefaultKeepWindow},
		{Snaps: 1, Window: 60}:              {1, DefaultKeepWindow},
		{Snaps: 1, Window: time.Second - 1}: {1, DefaultKeepWindow},
		{Snaps: 1, Window: time.Second}:     {1, time.Second},
		{Snaps: 1, Window: time.Minute}:     {1, time.Minute},
		{Snaps: 3, Window: time.Hour}:       {3, time.Hour},
		{Snaps: 5, Window: 365 * day}:       {5, 365 * day},
	} {
		if snaps, window := keep.rule(); snaps != want.Snaps || window != want.Window {
			t.Errorf("%+v.rule() = %d snapshots, %v; want %d and %v", keep, snaps, window, want.Snaps, want.Window)
		}
	}
}

// TestCollect_AWindowOfAMinute: the window is how far back from now nothing
// is collected, by the clock of Redis, and it may be short. What lies more
// than a minute back and before the live snapshot goes; what is inside the
// minute stays, and so does the live snapshot, whatever the window.
func TestCollect_AWindowOfAMinute(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	old := h.delta("users", "data", 10*time.Minute)
	recent := h.delta("users", "data", 30*time.Second)
	oldSnap := h.snap("users", 10*time.Minute, 1, `{"k1":1}`, true)
	live := h.snap("users", 30*time.Second, 2, `{"k1":1,"k2":2}`, true)

	// With an hour kept, nothing is old enough.
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Hour}); err != nil || res != (Collected{}) {
		t.Fatalf("Collect with an hour kept = %+v, %v; want nothing collected", res, err)
	}

	list, err := c.Collectable(ctx, "users", Keep{Snaps: 1, Window: time.Minute})
	if err != nil || list.Cut < h.now-60 || list.Cut > time.Now().Unix()-60 {
		t.Fatalf("Collectable = %+v, %v; want the cut a minute back", list, err)
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Minute}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect with a minute kept = %+v, %v; want the delta and the snapshot from ten minutes back", res, err)
	}
	if exists(store, old) || exists(store, oldSnap) || !exists(store, recent) || !exists(store, live) {
		t.Fatal("the objects from ten minutes back must be gone, and those from inside the minute still there")
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{recent}) {
		t.Fatalf("delta entries = %v, want %v", got, []string{recent})
	}
	if got := snapshots(t, c, "users"); !slices.Equal(got, []string{live}) {
		t.Fatalf("snapshot records = %v, want %v", got, []string{live})
	}
	if doc, err := ReadString(ctx, c.List(ctx, "users")); err != nil || doc != `{"k1":1,"k2":2}` {
		t.Fatalf("read after the Collect = %q, %v", doc, err)
	}

	// Two snapshots kept: however short the window, both stay, with the
	// deltas after the older one.
	h2 := newHistory(t, c, store)
	h2.delta("orders", "data", 10*time.Minute)
	h2.snap("orders", 10*time.Minute, 1, `{"k1":1}`, true)
	h2.delta("orders", "data", 5*time.Minute)
	h2.snap("orders", 5*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	if res, err := c.Collect(ctx, "orders", Keep{Snaps: 2, Window: time.Second}); err != nil || res != (Collected{}) {
		t.Fatalf("Collect with two snapshots and a second kept = %+v, %v; want nothing collected", res, err)
	}
}

// TestCollect_AReadInFlight: a catalog is written for days and never read.
// Then two reads overlap; the first to finish publishes the catalog's first
// snapshot while the other, which listed before it, has not fetched yet.
//
// With two snapshots kept — the default — a Collect at that moment deletes
// nothing: there is one snapshot, so everything before it is still part of
// what is kept, and the read in flight is whole.
//
// With one snapshot kept, the same Collect deletes what that snapshot holds
// and the read loses objects it listed. It fails; it does not return the
// catalog without those writes, and the next read is whole.
func TestCollect_AReadInFlight(t *testing.T) {
	const doc = `{"k1":1,"k2":2,"k3":3}`
	setup := func(t *testing.T) (*Client, context.Context, *ListResult, string) {
		c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
		h := newHistory(t, c, store)
		h.delta("users", "data", 5*day)
		h.delta("users", "data", 4*day)
		h.delta("users", "data", 3*day)
		early := c.List(ctx, "users") // listed with no snapshot: all three deltas, none fetched
		if early.Err != nil || early.LatestSnap != nil || len(early.Entries) != 3 {
			t.Fatalf("the early list = %+v", early)
		}
		// Another read finishes first; its snapshot stops at the third delta.
		return c, ctx, early, h.snap("users", 3*day, 3, doc, true)
	}

	t.Run("two snapshots kept", func(t *testing.T) {
		c, ctx, early, _ := setup(t)
		if res, err := c.Collect(ctx, "users", Keep{Snaps: 2, Window: day}); err != nil || res != (Collected{}) {
			t.Fatalf("Collect = %+v, %v; want nothing deleted", res, err)
		}
		if got, err := ReadString(ctx, early); err != nil || got != doc {
			t.Fatalf("the early read = %s, %v; want it whole", got, err)
		}
	})
	t.Run("one snapshot kept", func(t *testing.T) {
		c, ctx, early, live := setup(t)
		if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{Deltas: 2}) {
			t.Fatalf("Collect = %+v, %v; want the two deltas before the snapshot's second", res, err)
		}
		got, err := ReadString(ctx, early)
		if err == nil || !strings.Contains(err.Error(), "load deltas") {
			t.Fatalf("the early read = %q, %v; want it to fail on the collected deltas", got, err)
		}
		if snap, _ := liveSnap(ctx, c, "users"); snap == nil || snap.URI != live {
			t.Fatalf("the failed read changed the live snapshot: %+v", snap)
		}
		if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != doc {
			t.Fatalf("the next read = %s, %v", got, err)
		}
	})
}

// TestCollect_NothingWithoutASnapshot: a catalog that has never been
// snapshotted has nothing dead — its deltas are all there is — and an
// unknown catalog likewise. Neither is an error, and neither needs storage.
func TestCollect_NothingWithoutASnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t)
	h := newHistory(t, c, store)
	uri := h.delta("users", "data", 100*day)
	for _, catalog := range []string{"users", "nobody"} {
		list, err := c.Collectable(ctx, catalog, Keep{Snaps: 1, Window: day})
		if err != nil || list.Snap != nil || len(list.Deltas)+len(list.Snaps) != 0 {
			t.Fatalf("Collectable(%s) = %+v, %v", catalog, list, err)
		}
		if res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{}) {
			t.Fatalf("Collect(%s) = %+v, %v", catalog, res, err)
		}
	}
	if !exists(store, uri) || len(indexed(t, c, "users")) != 1 {
		t.Fatal("a catalog without a snapshot lost a delta")
	}
	for _, call := range []func() error{
		func() error { _, err := c.Collectable(ctx, "bad|name", Keep{}); return err },
		func() error { _, err := c.Collect(ctx, "bad|name", Keep{}); return err },
	} {
		if err := call(); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
			t.Fatalf("err = %v, want invalid catalog", err)
		}
	}
}

// guarded wraps a bucket so a test can decide what a delete does.
type guarded struct {
	*mem.Bucket
	deleteErr func(path string) error // nil result: delete for real
}

func (g guarded) Delete(ctx context.Context, path string) error {
	if err := g.deleteErr(path); err != nil {
		return err
	}
	return g.Bucket.Delete(ctx, path)
}

// The tests of the deleting itself keep one snapshot and one day: with the
// live snapshot stopping now, everything older than a day is dead.
var keepLeast = Keep{Snaps: 1, Window: day}

// TestCollect_AnIndexEntryGoesOnlyAfterItsObject: the object first, the
// index entry after it and only if the delete succeeded.
//
//   - A delete that fails (no permission) keeps the entry and the object,
//     is counted, and is the error returned — after the rest was collected.
//   - An object that is already gone is a success: its entry is removed.
//   - Once the delete works, the next Collect finishes the job.
func TestCollect_AnIndexEntryGoesOnlyAfterItsObject(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	var (
		mu     sync.Mutex
		denied = map[string]bool{}
	)
	c := newClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return guarded{Bucket: store.Bucket(bucket), deleteErr: func(path string) error {
			mu.Lock()
			defer mu.Unlock()
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	blocked := h.delta("users", "data", 5*day)
	missing := h.delta("users", "data", 4*day)
	plain := h.delta("users", "data", 3*day)
	blockedSnap := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	h.snap("users", 0, 9, `{"k1":1,"k2":2,"k3":3}`, true)

	for _, uri := range []string{blocked, blockedSnap} {
		_, _, path, _ := objkey.ParseURI(uri)
		denied[path] = true
	}
	_, bucket, path, _ := objkey.ParseURI(missing)
	_ = store.Bucket(bucket).Delete(ctx, path) // gone before Collect gets to it

	res, err := c.Collect(ctx, "users", keepLeast)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "2 objects") {
		t.Fatalf("err = %v, want the two refused deletes reported", err)
	}
	if res != (Collected{Deltas: 2, Snaps: 0, Failed: 2}) {
		t.Fatalf("Collect = %+v, want 2 deltas removed and 2 failures", res)
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{blocked}) {
		t.Fatalf("index = %v, want only the entry whose object could not be deleted", got)
	}
	if got := snapshots(t, c, "users"); len(got) != 2 || got[0] != blockedSnap {
		t.Fatalf("snapshot records = %v, want the one whose object could not be deleted and the live one", got)
	}
	if !exists(store, blocked) || !exists(store, blockedSnap) || exists(store, plain) {
		t.Fatal("storage does not match: the refused objects must remain, the plain one must be gone")
	}
	if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("read after a partial Collect = %s, %v", got, err)
	}

	mu.Lock()
	clear(denied)
	mu.Unlock()
	if res, err := c.Collect(ctx, "users", keepLeast); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect once deletes work = %+v, %v; want the two leftovers", res, err)
	}
	if len(indexed(t, c, "users")) != 0 || len(snapshots(t, c, "users")) != 1 || exists(store, blocked) || exists(store, blockedSnap) {
		t.Fatal("leftovers remain after the second Collect")
	}
}

// TestCollect_ABackendThatCannotDelete: with a backend that is not a
// storage.Deleter nothing is deleted, in storage or in the index, and
// Collect says why.
func TestCollect_ABackendThatCannotDelete(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	type plain struct{ storage.Storage } // Get and Put only
	c := newClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return plain{store.Bucket(bucket)}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	dead := h.delta("users", "data", 5*day)
	deadSnap := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	h.snap("users", 0, 9, `{"k1":1}`, true)

	res, err := c.Collect(ctx, "users", keepLeast)
	if !errors.Is(err, storage.ErrDeleteNotSupported) || res != (Collected{Failed: 2}) {
		t.Fatalf("Collect = %+v, %v; want ErrDeleteNotSupported and two failures", res, err)
	}
	if !exists(store, dead) || !exists(store, deadSnap) || len(indexed(t, c, "users")) != 1 || len(snapshots(t, c, "users")) != 2 {
		t.Fatal("something was deleted")
	}
}

// TestCollect_ManyEntriesAndFailuresInBetween: a history longer than one
// round — of deltas and of snapshots — is collected to the end, and entries
// that cannot be deleted in an early round do not stop the later ones or get
// retried forever.
func TestCollect_ManyEntriesAndFailuresInBetween(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	denied := map[string]bool{}
	attempts := 0
	c := newClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return guarded{Bucket: store.Bucket(bucket), deleteErr: func(path string) error {
			attempts++
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))

	const total = 2*collectPage + 300
	start := time.Now().Unix() - 3*86400 // everything starts three days back
	pipe := rdb.Pipeline()
	for i := 1; i <= total; i++ {
		id := TimeSeqID{Timestamp: start + int64(i/10), SeqID: int64(i%10 + 1)}
		path := objkey.DeltaPath("users", fmt.Sprintf("%032x", i))
		_ = putDelta(store, "data", path, "/a", MergeTypeReplace, `1`)
		pipe.ZAdd(ctx, prefix+":d:users", redis.Z{Score: id.Score(), Member: objkey.BuildURI("mem", "data", path)})
		if i == 3 || i == 4 || i == collectPage+7 {
			denied[path] = true
		}
	}
	const totalSnaps = collectPage + 200
	for i := 1; i <= totalSnaps; i++ {
		stop := TimeSeqID{Timestamp: start + int64(i), SeqID: 1}
		path := objkey.SnapPath("users", stop.String())
		_ = store.Bucket("snaps").Put(ctx, path, []byte(`{"a":1}`))
		pipe.ZAdd(ctx, prefix+":s:users", redis.Z{Score: stop.Score(), Member: objkey.BuildURI("mem", "snaps", path)})
		if i == 5 {
			denied[path] = true
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	newHistory(t, c, store).snap("users", 0, 9, `{"a":1}`, true)

	list, err := c.Collectable(ctx, "users", keepLeast)
	if err != nil || len(list.Deltas) != total || len(list.Snaps) != totalSnaps {
		t.Fatalf("Collectable listed %d deltas and %d snapshots, %v; want %d and %d", len(list.Deltas), len(list.Snaps), err, total, totalSnaps)
	}
	res, err := c.Collect(ctx, "users", keepLeast)
	if err == nil || res != (Collected{Deltas: total - 3, Snaps: totalSnaps - 1, Failed: 4}) {
		t.Fatalf("Collect = %+v, %v; want %d deltas and %d snapshots removed and 4 failures", res, err, total-3, totalSnaps-1)
	}
	if attempts != total+totalSnaps {
		t.Errorf("%d delete attempts for %d entries: each is tried once per Collect", attempts, total+totalSnaps)
	}
	if left := indexed(t, c, "users"); len(left) != 3 {
		t.Fatalf("%d entries left in the index, want the 3 whose objects remain", len(left))
	}
	if left := snapshots(t, c, "users"); len(left) != 2 {
		t.Fatalf("%d snapshot records left, want the one whose object remains and the live one", len(left))
	}
}

// TestCollect_RealWritesStayReadable_Redis goes through the whole life of a
// catalog with nothing planted: writes through WriteNotify, snapshots saved
// by reads, a Collect, more writes, another Collect. After every step the
// catalog reads as the sum of all its writes, and each Collect removes
// exactly what lay behind the live snapshot and outside the window — the
// second one including the first round's snapshot.
//
// Real writes cannot lie a day apart in a test, so this goes through
// collect, which takes the window as a duration: one snapshot, one second.
func TestCollect_RealWritesStayReadable_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const catalog = "acme/c42/orders"
	want := map[string]any{}
	var bodies []string
	n := 0
	write := func() {
		n++
		bodies = append(bodies, writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, n, n)).URI)
		want[fmt.Sprintf("k%d", n)] = float64(n)
	}
	readAndSnapshot := func() *SnapInfo {
		t.Helper()
		list := c.List(ctx, catalog)
		got, err := ReadMap(ctx, list)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("read = %v, %v; want %v", got, err, want)
		}
		if len(list.Entries) == 0 {
			return list.LatestSnap
		}
		stop := list.Entries[len(list.Entries)-1].TsSeq
		var snap *SnapInfo
		if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil && snap.StopTsSeq == stop }) {
			t.Fatal("the read's snapshot was not published")
		}
		return snap
	}

	var firstSnap *SnapInfo
	for round, wantRes := range []Collected{{Deltas: 3}, {Deltas: 4, Snaps: 1}} {
		write()
		write()
		write()
		time.Sleep(2100 * time.Millisecond) // the next write lands two seconds later
		write()
		snap := readAndSnapshot()
		if round == 0 {
			firstSnap = snap
		}

		res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: time.Second})
		if err != nil || res != wantRes {
			t.Fatalf("round %d: Collect = %+v, %v; want %+v", round, res, err, wantRes)
		}
		if left := indexed(t, c, catalog); len(left) != 1 {
			t.Fatalf("round %d: %d entries left in the index, want the newest write only", round, len(left))
		}
		if !exists(store, snap.URI) {
			t.Fatalf("round %d: the live snapshot was deleted", round)
		}
		readAndSnapshot()
	}
	if exists(store, firstSnap.URI) {
		t.Error("the first round's snapshot is still in storage after the second Collect")
	}
	for i, uri := range bodies {
		if newest := i == len(bodies)-1; exists(store, uri) != newest {
			t.Errorf("body %d of %d: in storage = %v; only the newest write's body should be left", i+1, len(bodies), !newest)
		}
	}
	if got := snapshots(t, c, catalog); len(got) != 1 {
		t.Errorf("snapshot records = %v, want the live one only", got)
	}
}
