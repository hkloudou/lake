package lake

import (
	"context"
	"encoding/json"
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
	if err := h.store.Bucket(bucket).Put(ctx, path, fmt.Appendf(nil, `{"k%d":%d}`, h.n, h.n)); err != nil {
		h.t.Fatal(err)
	}
	uri := objkey.BuildURI("mem", bucket, path)
	member, _ := json.Marshal([]any{MergeTypeRFC7396, "/", id.String(), uri})
	if err := h.c.rdb.ZAdd(ctx, h.c.idx.Prefix()+":d:"+catalog, redis.Z{Score: id.Score(), Member: string(member)}).Err(); err != nil {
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
		member, _ := json.Marshal([2]string{stop.String(), uri})
		if err := h.c.rdb.ZAdd(ctx, h.c.idx.Prefix()+":s:"+catalog, redis.Z{Score: stop.Score(), Member: string(member)}).Err(); err != nil {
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
	members, err := c.rdb.ZRange(context.Background(), c.idx.Prefix()+":s:"+catalog, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	var uris []string
	for _, m := range members {
		var arr [2]string
		_ = json.Unmarshal([]byte(m), &arr)
		uris = append(uris, arr[1])
	}
	return uris
}

// indexed returns the URIs of the catalog's delta entries, oldest first.
func indexed(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	members, err := c.rdb.ZRange(context.Background(), c.idx.Prefix()+":d:"+catalog, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	var uris []string
	for _, m := range members {
		var arr []any
		_ = json.Unmarshal([]byte(m), &arr)
		uris = append(uris, arr[3].(string))
	}
	return uris
}

// TestCollect_Redis is the rule end to end. The cut is the live snapshot's
// stop less the window: the deltas and snapshots from before it are listed
// and then deleted — objects and index entries — and nothing else is: not
// the absorbed delta inside the window, not a snapshot inside the window,
// not the live snapshot, not a write after it, nothing of the catalog one
// level down, and no file that the index has no record of.
func TestCollect_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	const catalog = "acme/.common/orders"

	dead1 := h.delta(catalog, "data", 3*time.Hour)
	dead2 := h.delta(catalog, "data2", 2*time.Hour) // a second bucket: every entry names its own
	kept := h.delta(catalog, "data", 30*time.Minute)
	// Recorded out of order, as late saves are: the latest stop is live.
	live := h.snap(catalog, 30*time.Minute, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	deadSnap2 := h.snap(catalog, 2*time.Hour, 2, `{"k1":1,"k2":2}`, true)
	deadSnap1 := h.snap(catalog, 3*time.Hour, 1, `{"k1":1}`, true)
	keptSnap := h.snap(catalog, 45*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	// Old files with no record: Collect goes by the index, not by the bucket.
	strayOld := h.snap(catalog, 4*time.Hour, 9, `{}`, false)
	strayBody := objkey.BuildURI("mem", "data", objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"))
	if err := store.Bucket("data").Put(ctx, objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	after := writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, `{"fresh":true}`).URI

	// One level down: old enough to be dead there, but not this catalog's.
	nestedDelta := h.delta(catalog+"/items", "data", 5*time.Hour)
	nestedSnap := h.snap(catalog+"/items", 5*time.Hour, 4, `{"k4":4}`, true)

	const want = `{"k1":1,"k2":2,"k3":3,"fresh":true}`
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
	// That read saves a new snapshot, which stops at the fresh write.
	waitFor(func() bool { s, _ := liveSnap(ctx, c, catalog); return s != nil && s.URI != live })
	newLive, _ := liveSnap(ctx, c, catalog)

	// The live snapshot stops at the fresh write, so the cut is one hour
	// before now: the objects from two and three hours ago are dead, the
	// ones from 30 and 45 minutes ago are inside the window.
	list, err := c.Collectable(ctx, catalog, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if list.Snap == nil || list.Snap.URI != newLive.URI || list.Cut != newLive.StopTsSeq.Timestamp-3600 {
		t.Fatalf("Collectable = %+v, want the live snapshot %s and a cut one hour before its stop", list, newLive.URI)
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
	if !exists(store, dead1) || !exists(store, deadSnap1) || len(indexed(t, c, catalog)) != 4 || len(snapshots(t, c, catalog)) != 5 {
		t.Fatal("Collectable deleted something")
	}

	var events []map[string]any
	c.Use(func(cat, event string, attrs map[string]any) {
		if event == "Collect" && cat == catalog {
			events = append(events, attrs)
		}
	})
	res, err := c.Collect(ctx, catalog, time.Hour)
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
	for _, uri := range []string{kept, keptSnap, live, newLive.URI, after, nestedDelta, nestedSnap, strayOld, strayBody} {
		if !exists(store, uri) {
			t.Errorf("%s was deleted", uri)
		}
	}
	if got := indexed(t, c, catalog); !slices.Equal(got, []string{kept, after}) {
		t.Errorf("index after Collect = %v, want %v", got, []string{kept, after})
	}
	if got, want := snapshots(t, c, catalog), []string{keptSnap, live, newLive.URI}; !slices.Equal(got, want) {
		t.Errorf("snapshot records after Collect = %v, want %v", got, want)
	}
	if got := snapshots(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedSnap}) {
		t.Errorf("the snapshot records of the catalog below = %v", got)
	}
	if got := indexed(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedDelta}) {
		t.Errorf("the index of the catalog below = %v", got)
	}
	if got := read(); got != want {
		t.Fatalf("after: read = %s, want %s", got, want)
	}
	if res, err := c.Collect(ctx, catalog, time.Hour); err != nil || res != (Collected{}) {
		t.Fatalf("second Collect = %+v, %v; want nothing left to do", res, err)
	}
}

// TestCollect_TheCutIsExact: the cut is a whole second. An entry of the
// second before it is dead whatever its seq; an entry of the cut's own
// second is kept. A window below one second means the default, seven days.
func TestCollect_TheCutIsExact(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	const week = 7 * 24 * time.Hour

	for catalog, tc := range map[string]struct {
		windows []time.Duration
		back    time.Duration // what each of those windows comes to
	}{
		"hourly": {[]time.Duration{time.Hour}, time.Hour},
		"weekly": {[]time.Duration{0, 5, week}, week},
	} {
		h.n = 999998
		before := h.delta(catalog, "data", tc.back+time.Second) // cut - 1 s, seq 999999
		h.n = 0
		h.delta(catalog, "data", tc.back) // the cut's second, seq 1
		h.snap(catalog, 0, 5, `{}`, true)

		for _, window := range tc.windows {
			list, err := c.Collectable(ctx, catalog, window)
			if err != nil || list.Cut != h.now-int64(tc.back/time.Second) || len(list.Deltas) != 1 || list.Deltas[0].URI != before {
				t.Fatalf("%s, window %v: dead = %+v, %v; want only %s", catalog, window, list, err, before)
			}
		}
		if list, err := c.Collectable(ctx, catalog, 2*tc.back); err != nil || len(list.Deltas) != 0 {
			t.Fatalf("%s, with twice the window: %+v, %v; want nothing dead", catalog, list, err)
		}
	}
}

// TestCollect_TheWindowIsAtLeastTenMinutes: a window shorter than
// MinCollectWindow is raised to it, so what lies within ten minutes of the
// live snapshot's stop is never dead, whatever window is asked for.
func TestCollect_TheWindowIsAtLeastTenMinutes(t *testing.T) {
	for window, want := range map[time.Duration]time.Duration{
		0: DefaultCollectWindow, 999 * time.Millisecond: DefaultCollectWindow,
		time.Second: MinCollectWindow, 9 * time.Minute: MinCollectWindow, MinCollectWindow: MinCollectWindow,
		11 * time.Minute: 11 * time.Minute, 24 * time.Hour: 24 * time.Hour,
	} {
		if got := collectWindow(window); got != want {
			t.Errorf("collectWindow(%v) = %v, want %v", window, got, want)
		}
	}

	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	dead := h.delta("users", "data", 11*time.Minute)
	recent := h.delta("users", "data", 9*time.Minute)
	deadSnap := h.snap("users", 11*time.Minute, 1, `{"k1":1}`, true)
	recentSnap := h.snap("users", 9*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	h.snap("users", 0, 5, `{"k1":1,"k2":2}`, true)

	for _, window := range []time.Duration{time.Second, time.Minute, MinCollectWindow} {
		list, err := c.Collectable(ctx, "users", window)
		if err != nil || list.Cut != h.now-600 || len(list.Deltas) != 1 || list.Deltas[0].URI != dead ||
			len(list.Snaps) != 1 || list.Snaps[0].URI != deadSnap {
			t.Fatalf("window %v: %+v, %v; want the cut ten minutes back and only what is older dead", window, list, err)
		}
	}
	if res, err := c.Collect(ctx, "users", time.Second); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect = %+v, %v; want one delta and one snapshot", res, err)
	}
	if !exists(store, recent) || !exists(store, recentSnap) || !slices.Equal(indexed(t, c, "users"), []string{recent}) {
		t.Fatal("something from the last ten minutes was collected")
	}
}

// TestCollect_AReadThatLosesAnObjectFailsWhole is the one thing the window
// does not cover. It is measured on the catalog's timeline, so a catalog
// that was written for hours and never read has all of that behind the cut
// the moment its first snapshot is published. A read that listed it before
// then, and has not fetched yet, loses the objects to a Collect in between:
// it fails, it does not return the catalog without those writes, and the
// next read is whole.
func TestCollect_AReadThatLosesAnObjectFailsWhole(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	h.delta("users", "data", 5*time.Hour)
	h.delta("users", "data", 4*time.Hour)
	h.delta("users", "data", 10*time.Minute)

	early := c.List(ctx, "users") // listed with no snapshot: all three deltas, none fetched
	if early.Err != nil || early.LatestSnap != nil || len(early.Entries) != 3 {
		t.Fatalf("the early list = %+v", early)
	}
	// Another read finishes first; its snapshot stops at the third delta.
	live := h.snap("users", 10*time.Minute, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	if res, err := c.Collect(ctx, "users", time.Hour); err != nil || res != (Collected{Deltas: 2}) {
		t.Fatalf("Collect = %+v, %v; want the two old deltas", res, err)
	}

	got, err := ReadString(ctx, early)
	if err == nil || !strings.Contains(err.Error(), "load deltas") {
		t.Fatalf("the early read = %q, %v; want it to fail on the collected deltas", got, err)
	}
	if snap, _ := liveSnap(ctx, c, "users"); snap == nil || snap.URI != live {
		t.Fatalf("the failed read changed the live snapshot: %+v", snap)
	}
	if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("the next read = %s, %v", got, err)
	}
}

// TestCollect_NothingWithoutASnapshot: a catalog that has never been
// snapshotted has nothing dead — its deltas are all there is — and an
// unknown catalog likewise. Neither is an error, and neither needs storage.
func TestCollect_NothingWithoutASnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t)
	h := newHistory(t, c, store)
	uri := h.delta("users", "data", 100*time.Hour)
	for _, catalog := range []string{"users", "nobody"} {
		list, err := c.Collectable(ctx, catalog, time.Hour)
		if err != nil || list.Snap != nil || len(list.Deltas)+len(list.Snaps) != 0 {
			t.Fatalf("Collectable(%s) = %+v, %v", catalog, list, err)
		}
		if res, err := c.Collect(ctx, catalog, time.Hour); err != nil || res != (Collected{}) {
			t.Fatalf("Collect(%s) = %+v, %v", catalog, res, err)
		}
	}
	if !exists(store, uri) || len(indexed(t, c, "users")) != 1 {
		t.Fatal("a catalog without a snapshot lost a delta")
	}
	for _, call := range []func() error{
		func() error { _, err := c.Collectable(ctx, "bad|name", time.Hour); return err },
		func() error { _, err := c.Collect(ctx, "bad|name", time.Hour); return err },
	} {
		if err := call(); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
			t.Fatalf("err = %v, want invalid catalog", err)
		}
	}
}

// guarded wraps a bucket so a test can decide what a delete does.
type guarded struct {
	storage.Storage
	deleteErr func(path string) error // nil result: delete for real
}

func (g guarded) Delete(ctx context.Context, path string) error {
	if err := g.deleteErr(path); err != nil {
		return err
	}
	return g.Storage.(storage.Deleter).Delete(ctx, path)
}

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
		return guarded{Storage: store.Bucket(bucket), deleteErr: func(path string) error {
			mu.Lock()
			defer mu.Unlock()
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	blocked := h.delta("users", "data", 5*time.Hour)
	missing := h.delta("users", "data", 4*time.Hour)
	plain := h.delta("users", "data", 3*time.Hour)
	blockedSnap := h.snap("users", 5*time.Hour, 1, `{"k1":1}`, true)
	h.snap("users", 0, 9, `{"k1":1,"k2":2,"k3":3}`, true)

	for _, uri := range []string{blocked, blockedSnap} {
		_, _, path, _ := objkey.ParseURI(uri)
		denied[path] = true
	}
	_, bucket, path, _ := objkey.ParseURI(missing)
	_ = store.Bucket(bucket).(storage.Deleter).Delete(ctx, path) // gone before Collect gets to it

	res, err := c.Collect(ctx, "users", time.Hour)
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
	if res, err := c.Collect(ctx, "users", time.Hour); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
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
	dead := h.delta("users", "data", 5*time.Hour)
	deadSnap := h.snap("users", 5*time.Hour, 1, `{"k1":1}`, true)
	h.snap("users", 0, 9, `{"k1":1}`, true)

	res, err := c.Collect(ctx, "users", time.Hour)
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
		return guarded{Storage: store.Bucket(bucket), deleteErr: func(path string) error {
			attempts++
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))

	const total = 2*collectPage + 300
	now := time.Now().Unix()
	pipe := rdb.Pipeline()
	for i := 1; i <= total; i++ {
		id := TimeSeqID{Timestamp: now - 86400 + int64(i/10), SeqID: int64(i%10 + 1)}
		path := objkey.DeltaPath("users", fmt.Sprintf("%032x", i))
		_ = store.Bucket("data").Put(ctx, path, []byte(`1`))
		member, _ := json.Marshal([]any{MergeTypeReplace, "/a", id.String(), objkey.BuildURI("mem", "data", path)})
		pipe.ZAdd(ctx, prefix+":d:users", redis.Z{Score: id.Score(), Member: string(member)})
		if i == 3 || i == 4 || i == collectPage+7 {
			denied[path] = true
		}
	}
	const totalSnaps = collectPage + 200
	for i := 1; i <= totalSnaps; i++ {
		stop := TimeSeqID{Timestamp: now - 86400 + int64(i), SeqID: 1}
		path := objkey.SnapPath("users", stop.String())
		_ = store.Bucket("snaps").Put(ctx, path, []byte(`{"a":1}`))
		member, _ := json.Marshal([2]string{stop.String(), objkey.BuildURI("mem", "snaps", path)})
		pipe.ZAdd(ctx, prefix+":s:users", redis.Z{Score: stop.Score(), Member: string(member)})
		if i == 5 {
			denied[path] = true
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	newHistory(t, c, store).snap("users", 0, 9, `{"a":1}`, true)

	list, err := c.Collectable(ctx, "users", time.Hour)
	if err != nil || len(list.Deltas) != total || len(list.Snaps) != totalSnaps {
		t.Fatalf("Collectable listed %d deltas and %d snapshots, %v; want %d and %d", len(list.Deltas), len(list.Snaps), err, total, totalSnaps)
	}
	res, err := c.Collect(ctx, "users", time.Hour)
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
// exactly what lay more than the window behind the live snapshot — the
// second one including the first round's snapshot.
//
// Real writes cannot lie ten minutes apart in a test, so this goes through
// collect, which is Collect without the minimum window.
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

		res, err := c.collect(ctx, catalog, time.Second)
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
