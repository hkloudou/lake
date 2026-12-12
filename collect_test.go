package lake

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	if err := redisOf(h.c).ZAdd(ctx, keyOf(h.c, ":d:"+catalog), redis.Z{Score: id.Score(), Member: uri}).Err(); err != nil {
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
		if err := redisOf(h.c).ZAdd(ctx, keyOf(h.c, ":s:"+catalog), redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
			h.t.Fatal(err)
		}
	}
	return uri
}

// at is the tsSeq of an entry planted `ago` before now with that seq.
func (h *history) at(ago time.Duration, seq int64) TimeSeqID {
	return TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: seq}
}

func exists(store *mem.Store, uri string) bool {
	_, bucket, path, _ := objkey.ParseURI(uri)
	_, err := store.Bucket(bucket).Get(context.Background(), path)
	return err == nil
}

// snapshots returns the URIs of the catalog's snapshot records, oldest first.
func snapshots(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := redisOf(c).ZRange(context.Background(), keyOf(c, ":s:"+catalog), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

// indexed returns the URIs of the catalog's delta entries, oldest first.
func indexed(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := redisOf(c).ZRange(context.Background(), keyOf(c, ":d:"+catalog), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

const day = 24 * time.Hour

// TestCollect is the rule end to end, with two snapshots and one day
// kept. The line is the newest snapshot from before the day: what lies
// before it is listed and then deleted — objects and index entries — and
// nothing else is: not that snapshot or the delta it stops at, not an
// absorbed delta or a superseded snapshot after it, not a write after the
// newest, nothing of the catalog one level down, and no file that the index
// has no record of.
func TestCollect(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	const catalog = "acme/.common/orders"
	keep := Keep{Snaps: 2, Window: day}

	dead := h.delta(catalog, "data", 3*day)
	atLine := h.delta(catalog, "data2", 2*day) // a second bucket: every entry names its own
	recent := h.delta(catalog, "data", 20*time.Hour)
	newest := h.delta(catalog, "data", 10*time.Hour)
	// Recorded out of order, as late saves are: the latest stop is live.
	live := h.snap(catalog, 10*time.Hour, 4, `{"k1":1,"k2":2,"k3":3,"k4":4}`, true)
	lineSnap := h.snap(catalog, 2*day, 2, `{"k1":1,"k2":2}`, true)
	deadSnap := h.snap(catalog, 3*day, 1, `{"k1":1}`, true)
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
	// The two newest snapshots are from inside the day, and so is the one
	// from twenty hours back. The newest from before the day stops two days
	// back: that is the line, to the tsSeq.
	if list.Snap == nil || list.Snap.URI != newLive.URI || list.Line != h.at(2*day, 2) {
		t.Fatalf("Collectable = %+v, want the live snapshot %s and the line at the snapshot of two days back", list, newLive.URI)
	}
	var deltas, snaps []string
	for _, d := range list.Deltas {
		deltas = append(deltas, d.URI)
	}
	for _, s := range list.Snaps {
		snaps = append(snaps, s.URI)
	}
	if !slices.Equal(deltas, []string{dead}) || !slices.Equal(snaps, []string{deadSnap}) {
		t.Fatalf("listed deltas %v and snaps %v;\nwant deltas %v and snaps %v", deltas, snaps, []string{dead}, []string{deadSnap})
	}
	if !exists(store, dead) || !exists(store, deadSnap) || len(indexed(t, c, catalog)) != 5 || len(snapshots(t, c, catalog)) != 5 {
		t.Fatal("Collectable deleted something")
	}

	var events []map[string]any
	c.Use(func(cat, event string, attrs map[string]any) {
		if event == "Collect" && cat == catalog {
			events = append(events, attrs)
		}
	})
	res, err := c.Collect(ctx, catalog, keep)
	if err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect = %+v, %v; want 1 delta and 1 snapshot", res, err)
	}
	if len(events) != 1 || events[0]["deltas"] != 1 || events[0]["snaps"] != 1 || events[0]["failed"] != 0 {
		t.Errorf("Collect events = %v", events)
	}
	for _, uri := range []string{dead, deadSnap} {
		if exists(store, uri) {
			t.Errorf("%s is still in storage", uri)
		}
	}
	for _, uri := range []string{atLine, lineSnap, recent, newest, recentSnap, live, newLive.URI, after, nestedDelta, nestedSnap, strayOld, strayBody} {
		if !exists(store, uri) {
			t.Errorf("%s was deleted", uri)
		}
	}
	if got, want := indexed(t, c, catalog), []string{atLine, recent, newest, after}; !slices.Equal(got, want) {
		t.Errorf("index after Collect = %v, want %v", got, want)
	}
	if got, want := snapshots(t, c, catalog), []string{lineSnap, recentSnap, live, newLive.URI}; !slices.Equal(got, want) {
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
// written for a month is far outside the window, and still its newest
// snapshots stay, with every delta after the oldest of them. That snapshot
// is the line, and what goes is what lies before it. A catalog with fewer snapshots than are to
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

	dead := func(keep Keep) (line TimeSeqID, deltas, snaps []string) {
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
		return list.Line, deltas, snaps
	}
	for _, tc := range []struct {
		keep   int
		line   TimeSeqID // the stop of the oldest snapshot kept
		deltas []string
		snaps  []string
	}{
		{1, h.at(30*day, 3), []string{d1, d2, d3}, []string{s1, s2}},
		{2, h.at(31*day, 2), []string{d1, d2}, []string{s1}},
		{3, h.at(40*day, 1), []string{d1}, nil},
	} {
		line, deltas, snaps := dead(Keep{Snaps: tc.keep, Window: 7 * day})
		if line != tc.line || !slices.Equal(deltas, tc.deltas) || !slices.Equal(snaps, tc.snaps) {
			t.Errorf("keeping %d: line %v, deltas %v, snaps %v;\nwant the line %v, deltas %v, snaps %v", tc.keep, line, deltas, snaps, tc.line, tc.deltas, tc.snaps)
		}
	}
	// More snapshots to keep than there are: nothing is dead, however many
	// were asked for. "All of them" is a number too.
	for _, keep := range []int{4, 1 << 40, math.MaxInt} {
		if line, deltas, snaps := dead(Keep{Snaps: keep, Window: 7 * day}); line != (TimeSeqID{}) || len(deltas)+len(snaps) != 0 {
			t.Errorf("keeping %d of 3 snapshots: line %v, deltas %v, snaps %v; want nothing dead", keep, line, deltas, snaps)
		}
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: math.MaxInt}); err != nil || res != (Collected{}) {
		t.Errorf("Collect keeping every snapshot = %+v, %v; want nothing collected", res, err)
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

// TestCollect_ASnapshotSavedTwiceCountsOnce: two processes with different
// snapshot targets that read the same state each save a snapshot, and the
// catalog has two records at one stop. They are one snapshot in two places.
// Keeping two snapshots means two different stops: the one saved twice and
// the one before it — three records — and never the same snapshot twice
// with the one before it collected. Keeping one keeps both copies of it.
func TestCollect_ASnapshotSavedTwiceCountsOnce(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	d1 := h.delta("users", "data", 5*day)
	d2 := h.delta("users", "data", 3*day)
	h.delta("users", "data", 2*day)
	oldest := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	older := h.snap("users", 3*day, 2, `{"k1":1,"k2":2}`, true)
	live := h.snap("users", 2*day, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	// The same stop as the live one, saved by another process to another bucket.
	twinPath := objkey.SnapPath("users", h.at(2*day, 3).String())
	twin := objkey.BuildURI("mem", "snaps2", twinPath)
	if err := store.Bucket("snaps2").Put(ctx, twinPath, []byte(`{"k1":1,"k2":2,"k3":3}`)); err != nil {
		t.Fatal(err)
	}
	if err := redisOf(c).ZAdd(ctx, keyOf(c, ":s:users"), redis.Z{Score: h.at(2*day, 3).Score(), Member: twin}).Err(); err != nil {
		t.Fatal(err)
	}

	list, err := c.Collectable(ctx, "users", Keep{Snaps: 2, Window: day})
	if err != nil || list.Line != h.at(3*day, 2) || len(list.Snaps) != 1 || list.Snaps[0].URI != oldest || len(list.Deltas) != 1 || list.Deltas[0].URI != d1 {
		t.Fatalf("keeping two: %+v, %v; want the line at the stop before the one saved twice, and only what is before it dead", list, err)
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 2, Window: day}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect keeping two = %+v, %v", res, err)
	}
	if got, want := snapshots(t, c, "users"), []string{older, live, twin}; !slices.Equal(got, want) {
		t.Fatalf("snapshot records = %v, want %v: two stops, three records", got, want)
	}

	// A catalog whose only two records are one stop has one snapshot: with
	// two to keep, nothing is dead.
	h2 := newHistory(t, c, store)
	h2.delta("solo", "data", 3*day)
	h2.snap("solo", 3*day, 1, `{"k1":1}`, true)
	if err := redisOf(c).ZAdd(ctx, keyOf(c, ":s:solo"), redis.Z{Score: h2.at(3*day, 1).Score(), Member: "mem://snaps2/solo/x.snap"}).Err(); err != nil {
		t.Fatal(err)
	}
	if list, err := c.Collectable(ctx, "solo", Keep{Snaps: 2, Window: day}); err != nil || list.Line != (TimeSeqID{}) {
		t.Fatalf("one stop recorded twice, keeping two: %+v, %v; want no line", list, err)
	}

	// Keeping one: the line is the stop saved twice, and both copies stay.
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect keeping one = %+v, %v; want the older snapshot and the delta before the line", res, err)
	}
	if got, want := snapshots(t, c, "users"), []string{live, twin}; !slices.Equal(got, want) {
		t.Fatalf("snapshot records = %v, want both copies of the live one", got)
	}
	if exists(store, d2) || !exists(store, live) || !exists(store, twin) {
		t.Fatal("the delta before the line must be gone, and both copies of the live snapshot still there")
	}
	if doc, err := ReadString(ctx, c.List(ctx, "users")); err != nil || doc != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("read = %q, %v", doc, err)
	}
}

// TestCollect_TheLineIsATsSeq: the line is the stop of a snapshot, and what
// is dead is what lies before it by tsSeq — not by second.
//
// Where the count of snapshots sets the line, an entry of the snapshot's own
// second with a lower seq is dead, and the entry at the stop and the one
// after it are kept. Where the window sets it, the line is the newest
// snapshot from before the window: one that stops just inside the window is
// no line, and the deltas between the line and the window stay too. Without
// a snapshot from before the window nothing is dead. The zero Keep is two
// snapshots and seven days.
func TestCollect_TheLineIsATsSeq(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	// Set by the count: the second-newest snapshot stops ten days back, at
	// seq 5 of its second.
	h.n = 999998
	before := h.delta("bycount", "data", 10*day+time.Second) // the second before, seq 999999
	h.n = 3
	below := h.delta("bycount", "data", 10*day)  // the snapshot's own second, seq 4
	atStop := h.delta("bycount", "data", 10*day) // seq 5: the write the snapshot stops at
	above := h.delta("bycount", "data", 10*day)  // seq 6
	h.snap("bycount", 10*day, 5, `{}`, true)
	h.snap("bycount", 9*day, 5, `{}`, true)

	// Set by the window: one snapshot from just before the seven days, one
	// from just inside them, one from now.
	h.n = 10
	old := h.delta("bywindow", "data", 7*day+20*time.Second)
	between := h.delta("bywindow", "data", 7*day+5*time.Second) // before the window, after the line
	h.snap("bywindow", 7*day+10*time.Second, 5, `{}`, true)
	h.snap("bywindow", 7*day-10*time.Second, 5, `{}`, true)
	h.snap("bywindow", 0, 5, `{}`, true)

	uris := func(list *Collectable) (out []string) {
		for _, d := range list.Deltas {
			out = append(out, d.URI)
		}
		return out
	}
	for _, keep := range []Keep{{}, {Snaps: 2, Window: 7 * day}, {Snaps: -3, Window: -time.Hour}} {
		list, err := c.Collectable(ctx, "bycount", keep)
		if err != nil || list.Line != h.at(10*day, 5) || !slices.Equal(uris(list), []string{before, below}) || len(list.Snaps) != 0 {
			t.Fatalf("bycount, %+v: %+v, %v; want the line at the second-newest snapshot and dead what is before it: %s, %s", keep, list, err, before, below)
		}
		list, err = c.Collectable(ctx, "bywindow", keep)
		if err != nil || list.Line != h.at(7*day+10*time.Second, 5) || !slices.Equal(uris(list), []string{old}) || len(list.Snaps) != 0 {
			t.Fatalf("bywindow, %+v: %+v, %v; want the line at the snapshot from before the window and only %s dead", keep, list, err, old)
		}
	}
	if list, err := c.Collectable(ctx, "bywindow", Keep{Window: 8 * day}); err != nil || list.Line != (TimeSeqID{}) || len(list.Deltas) != 0 {
		t.Fatalf("bywindow, with eight days kept: %+v, %v; want no line and nothing dead", list, err)
	}
	if res, err := c.Collect(ctx, "bycount", Keep{}); err != nil || res != (Collected{Deltas: 2}) {
		t.Fatalf("Collect = %+v, %v; want the two deltas before the line", res, err)
	}
	if got := indexed(t, c, "bycount"); !slices.Equal(got, []string{atStop, above}) {
		t.Fatalf("index = %v; want the write at the stop and the one after it", got)
	}
	_ = between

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

// TestCollect_MaximumWindow: the largest duration keeps all of this history;
// rounding it to seconds must not turn it into a negative retention window.
func TestCollect_MaximumWindow(t *testing.T) {
	c, store, ctx := newMemClient(t)
	h := newHistory(t, c, store)
	delta := h.delta("users", "data", 3*day)
	older := h.snap("users", 2*day, 2, `{"k1":1}`, true)
	newest := h.snap("users", day, 3, `{"k1":1}`, true)
	keep := Keep{Snaps: 1, Window: time.Duration(math.MaxInt64)}

	list, err := c.Collectable(ctx, "users", keep)
	if err != nil {
		t.Fatal(err)
	}
	if list.Line != (TimeSeqID{}) || len(list.Deltas)+len(list.Snaps) != 0 {
		t.Errorf("maximum window marked history dead: %+v", list)
	}
	if res, err := c.Collect(ctx, "users", keep); err != nil || res != (Collected{}) {
		t.Errorf("Collect with maximum window = %+v, %v; want nothing collected", res, err)
	}
	for _, uri := range []string{delta, older, newest} {
		if !exists(store, uri) {
			t.Errorf("maximum window deleted %s", uri)
		}
	}
}

// TestCollect_AWindowOfAMinute: the window is how far back from now nothing
// is collected, by the clock of Redis, and it may be short. The line is the
// newest snapshot that stops more than a minute back; what lies before it
// goes, and it stays with everything after it.
func TestCollect_AWindowOfAMinute(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	old := h.delta("users", "data", 10*time.Minute)
	mid := h.delta("users", "data", 3*time.Minute)
	recent := h.delta("users", "data", 30*time.Second)
	oldSnap := h.snap("users", 10*time.Minute, 1, `{"k1":1}`, true)
	midSnap := h.snap("users", 3*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	live := h.snap("users", 30*time.Second, 3, `{"k1":1,"k2":2,"k3":3}`, true)

	// With an hour kept, no snapshot is from before the window.
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Hour}); err != nil || res != (Collected{}) {
		t.Fatalf("Collect with an hour kept = %+v, %v; want nothing collected", res, err)
	}

	list, err := c.Collectable(ctx, "users", Keep{Snaps: 1, Window: time.Minute})
	if err != nil || list.Line != h.at(3*time.Minute, 2) {
		t.Fatalf("Collectable = %+v, %v; want the line at the snapshot of three minutes back", list, err)
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Minute}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect with a minute kept = %+v, %v; want the delta and the snapshot from ten minutes back", res, err)
	}
	if exists(store, old) || exists(store, oldSnap) || !exists(store, mid) || !exists(store, midSnap) || !exists(store, recent) || !exists(store, live) {
		t.Fatal("the objects from before the line must be gone, and those from the line on still there")
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{mid, recent}) {
		t.Fatalf("delta entries = %v, want %v", got, []string{mid, recent})
	}
	if got := snapshots(t, c, "users"); !slices.Equal(got, []string{midSnap, live}) {
		t.Fatalf("snapshot records = %v, want %v", got, []string{midSnap, live})
	}
	if doc, err := ReadString(ctx, c.List(ctx, "users")); err != nil || doc != `{"k1":1,"k2":2,"k3":3}` {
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
			t.Fatalf("Collect = %+v, %v; want the two deltas before the snapshot", res, err)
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

// The tests of the deleting itself keep one snapshot and one day, and their
// live snapshot stops two days back: it is the line, and everything before
// it is dead.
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
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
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
	h.snap("users", 2*day, 9, `{"k1":1,"k2":2,"k3":3}`, true)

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
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return plain{store.Bucket(bucket)}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	dead := h.delta("users", "data", 5*day)
	deadSnap := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	h.snap("users", 2*day, 9, `{"k1":1}`, true)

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
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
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
	newHistory(t, c, store).snap("users", 2*day, 9, `{"a":1}`, true)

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

// TestCollect_RealWritesStayReadable goes through the whole life of a
// catalog with nothing planted: writes through WriteNotify, snapshots saved
// by reads, a Collect, more writes, another Collect. After every step the
// catalog reads as the sum of all its writes, and each Collect removes
// exactly what lies before the live snapshot — the second one including the
// first round's snapshot.
//
// One snapshot and one second are kept. A Collect right after the read finds
// nothing: the snapshot stops inside the window. Once it has aged past the
// second it is the line, and the writes before it go, to the tsSeq: they
// were all made within the same moment as the write it stops at.
func TestCollect_RealWritesStayReadable(t *testing.T) {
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
		write()
		snap := readAndSnapshot()
		if round == 0 {
			firstSnap = snap
			if res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: time.Second}); err != nil || res != (Collected{}) {
				t.Fatalf("Collect while the snapshot is inside the window = %+v, %v; want nothing collected", res, err)
			}
		}
		time.Sleep(2100 * time.Millisecond) // the snapshot ages past the window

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

// TestCollect_StopsDeletingWhenItsContextIsDone: a Collect that is told to
// stop deletes nothing more. The objects it has not got to are not tried, so
// they are not counted as failed; the run ends with the context's error, and
// the next run picks up where this one stopped.
func TestCollect_StopsDeletingWhenItsContextIsDone(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store := mem.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	deletes := 0
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return guarded{Bucket: store.Bucket(bucket), deleteErr: func(string) error {
			if deletes++; deletes == 3 {
				cancel() // the third delete is the last one: it goes through, then the run is told to stop
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	for i := 0; i < 10; i++ {
		h.delta("users", "data", 5*day)
	}
	h.snap("users", 2*day, 99, `{"k1":1}`, true)

	res, err := c.Collect(ctx, "users", keepLeast)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the context's error", err)
	}
	if deletes != 3 || res.Failed != 0 {
		t.Fatalf("%d objects were deleted and %d counted as failed; want 3 and 0 (result %+v)", deletes, res.Failed, res)
	}

	// The next run finishes the job: the three objects that are gone count
	// as deleted, the seven that are left are deleted now.
	res, err = c.Collect(context.Background(), "users", keepLeast)
	if err != nil || res != (Collected{Deltas: 10}) {
		t.Fatalf("the next run = %+v, %v; want all ten entries collected", res, err)
	}
}
