package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests run the Sampler end to end against Redis. The naming used is
// the one the Sampler was shaped for — "<tenant>/<company>/<field>", with a
// "_common" tenant holding data every tenant reads — but nothing in Lake
// knows that layout: it lives in each test's names function.

type nDoc struct {
	N int `json:"n"`
}

// sumOfInputs is a loader that adds up the "n" of every input document.
func sumOfInputs(runs *atomic.Int64) func(context.Context, [2]string, []*ListResult) (int, error) {
	return func(ctx context.Context, _ [2]string, in []*ListResult) (int, error) {
		runs.Add(1)
		sum := 0
		for _, l := range in {
			doc, err := Read[nDoc](ctx, l)
			if err != nil {
				return 0, err
			}
			sum += doc.N
		}
		return sum, nil
	}
}

// ownAndCommon: a tenant's own orders document plus the shared profile document.
func ownAndCommon(k [2]string) []string {
	return []string{k[0] + "/" + k[1] + "/orders", "_common/" + k[1] + "/profile"}
}

// TestSampleRecomputesWhenAnyInputChanges_Redis is the Sampler's contract in
// one test: the value is cached while every catalog it reads is unchanged,
// and a write to ANY of them — the tenant's own or the shared one —
// recomputes it.
func TestSampleRecomputesWhenAnyInputChanges_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	const cc = "c42"
	writeDelta(t, c, store, "A/"+cc+"/orders", "/", MergeTypeReplace, `{"n":1}`)
	writeDelta(t, c, store, "_common/"+cc+"/profile", "/", MergeTypeReplace, `{"n":10}`)

	var runs atomic.Int64
	risk := NewSampler("risk", ownAndCommon, sumOfInputs(&runs))
	key := [2]string{"A", cc}
	expect := func(step string, want int, wantRuns int64) {
		t.Helper()
		v, err := risk.Sample(ctx, c, key)
		if err != nil || v != want || runs.Load() != wantRuns {
			t.Fatalf("%s: v=%d err=%v runs=%d, want v=%d runs=%d", step, v, err, runs.Load(), want, wantRuns)
		}
	}

	expect("first call computes", 11, 1)
	expect("unchanged inputs hit the cache", 11, 1)

	writeDelta(t, c, store, "_common/"+cc+"/profile", "/", MergeTypeReplace, `{"n":20}`)
	expect("a write to the shared input recomputes", 21, 2)

	writeDelta(t, c, store, "A/"+cc+"/orders", "/", MergeTypeReplace, `{"n":2}`)
	expect("a write to the own input recomputes", 22, 3)
	expect("and the new value is cached", 22, 3)

	// The memo is one field per key, named by the key's JSON.
	if ok, err := c.sampleRdb.HExists(ctx, c.idx.SampleKey("risk"), `["A","c42"]`).Result(); err != nil || !ok {
		t.Fatalf(`memo field ["A","c42"] missing: ok=%v err=%v`, ok, err)
	}

	// Another tenant, same company: its own field, its own computation.
	writeDelta(t, c, store, "B/"+cc+"/orders", "/", MergeTypeReplace, `{"n":5}`)
	if v, err := risk.Sample(ctx, c, [2]string{"B", cc}); err != nil || v != 25 || runs.Load() != 4 {
		t.Fatalf("tenant B: v=%d err=%v runs=%d, want 25 with one more run", v, err, runs.Load())
	}
	expect("tenant A is untouched by tenant B's write", 22, 4)
}

// TestSampleSurvivesSnapshot_Redis: a read that turns the deltas into a
// snapshot changes how the document is stored, not what it says — the cached
// value stays valid.
func TestSampleSurvivesSnapshot_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":7}`)

	var runs atomic.Int64
	s := NewSampler("n", oneCatalog, func(ctx context.Context, _ string, in []*ListResult) (int, error) {
		runs.Add(1)
		doc, err := Read[nDoc](ctx, in[0]) // this read saves a snapshot in the background
		if err != nil {
			return 0, err
		}
		return doc.N, nil
	})
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 7 {
		t.Fatalf("first Sample: v=%d err=%v", v, err)
	}
	if !waitFor(func() bool { snap, _ := c.idx.GetLatestSnap(ctx, "users"); return snap != nil }) {
		t.Fatal("snapshot not persisted")
	}
	if l := c.List(ctx, "users"); l.Err != nil || len(l.Entries) != 0 || l.LatestSnap == nil {
		t.Fatalf("test setup: the listing must now be snapshot-only, got %+v", l)
	}
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 7 || runs.Load() != 1 {
		t.Fatalf("Sample after snapshot: v=%d err=%v runs=%d, want the cached 7", v, err, runs.Load())
	}
}

// TestSampleNamesArePartOfTheVersion_Redis: two Samplers sharing an
// indicator and a key but reading different catalogs never serve each
// other's entry — which is also what happens when a names function is
// edited and redeployed.
func TestSampleNamesArePartOfTheVersion_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	loader := func(v int) func(context.Context, string, []*ListResult) (int, error) {
		return func(context.Context, string, []*ListResult) (int, error) { return v, nil }
	}
	before := NewSampler("ind", func(k string) []string { return []string{k + "/a"} }, loader(1))
	after := NewSampler("ind", func(k string) []string { return []string{k + "/a", k + "/b"} }, loader(2))

	if v, err := before.Sample(ctx, c, "x"); err != nil || v != 1 {
		t.Fatalf("before: v=%d err=%v", v, err)
	}
	if v, err := after.Sample(ctx, c, "x"); err != nil || v != 2 {
		t.Fatalf("after the names changed: v=%d err=%v, want a recomputed 2", v, err)
	}
}

// TestBatchSample_HitsMissesAndSharedInput_Redis: many keys in one call —
// results come back by key, cached keys do not run the loader, and a write
// to a catalog several keys share recomputes exactly those keys.
func TestBatchSample_HitsMissesAndSharedInput_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "A/c1/orders", "/", MergeTypeReplace, `{"n":1}`)
	writeDelta(t, c, store, "B/c1/orders", "/", MergeTypeReplace, `{"n":2}`)
	writeDelta(t, c, store, "A/c2/orders", "/", MergeTypeReplace, `{"n":3}`)
	writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeReplace, `{"n":10}`)
	writeDelta(t, c, store, "_common/c2/profile", "/", MergeTypeReplace, `{"n":20}`)

	var runs atomic.Int64
	risk := NewSampler("risk", ownAndCommon, sumOfInputs(&runs))
	a1, b1, a2 := [2]string{"A", "c1"}, [2]string{"B", "c1"}, [2]string{"A", "c2"}
	keys := [][2]string{a1, b1, a2, a1} // a duplicate key is one entry

	check := func(step string, want map[[2]string]int, wantRuns int64) {
		t.Helper()
		out := risk.Batch(ctx, c, keys)
		if len(out) != len(want) {
			t.Fatalf("%s: %d results, want %d", step, len(out), len(want))
		}
		for k, w := range want {
			r := out[k]
			if r == nil || r.Err != nil || r.Value != w {
				t.Fatalf("%s: key %v = %+v, want %d", step, k, r, w)
			}
		}
		if got := runs.Load(); got != wantRuns {
			t.Fatalf("%s: loader ran %d times in total, want %d", step, got, wantRuns)
		}
	}

	check("first batch computes every key", map[[2]string]int{a1: 11, b1: 12, a2: 23}, 3)
	check("second batch is all hits", map[[2]string]int{a1: 11, b1: 12, a2: 23}, 3)

	writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeReplace, `{"n":100}`)
	check("a write to c1's shared document recomputes A/c1 and B/c1 only", map[[2]string]int{a1: 101, b1: 102, a2: 23}, 5)

	writeDelta(t, c, store, "B/c1/orders", "/", MergeTypeReplace, `{"n":7}`)
	check("a write to one tenant's document recomputes that key only", map[[2]string]int{a1: 101, b1: 107, a2: 23}, 6)

	if n, err := c.sampleRdb.HLen(ctx, c.idx.SampleKey("risk")).Result(); err != nil || n != 3 {
		t.Fatalf("memo hash holds %d fields (err=%v), want 3 — one per key", n, err)
	}
}

// TestBatchSample_SharedInputReadConcurrently_Redis: one listing feeds every
// key that reads it, and their loaders run at the same time. A Read* stores
// the bodies it fetches on the ListResult it is given, so each loader must
// get a copy of its own. Run with -race: without the copies this test is a
// data race on the shared Entries.
func TestBatchSample_SharedInputReadConcurrently_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	for i := 0; i < 5; i++ {
		writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, i, i))
	}

	tenants := []string{"A", "B", "C", "D", "E", "F", "G", "H"}
	keys := make([][2]string, len(tenants))
	for i, tenant := range tenants {
		keys[i] = [2]string{tenant, "c1"}
	}
	// Hold every loader until all of them have started, so they all read the
	// shared listing at once (8 loaders fit inside Batch's limit of 10).
	var started sync.WaitGroup
	started.Add(len(keys))
	gate := make(chan struct{})
	go func() { started.Wait(); close(gate) }()

	shared := NewSampler("shared",
		func(k [2]string) []string { return []string{"_common/" + k[1] + "/profile"} },
		func(ctx context.Context, _ [2]string, in []*ListResult) (int, error) {
			started.Done()
			select {
			case <-gate:
			case <-time.After(5 * time.Second):
				return 0, errors.New("loaders did not all start")
			}
			doc, err := ReadMap(ctx, in[0])
			return len(doc), err
		})
	for k, r := range shared.Batch(ctx, c, keys) {
		if r.Err != nil || r.Value != 5 {
			t.Errorf("key %v = %+v, want 5 fields", k, r)
		}
	}
}

// TestSampleLoaderErrorIsReturnedAndNotCached_Redis: the caller gets the
// loader's own error (errors.Is works), nothing is written to the memo, and
// the next call runs the loader again.
// TestBatchSample_LoaderPanicIsThatKeysError_Redis: the loader runs on a
// goroutine Batch started, where the caller's recover cannot reach it. A
// panic there must come back as that key's error: it does not end the
// process, does not fail the other keys, and is never cached.
func TestBatchSample_LoaderPanicIsThatKeysError_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	var runs atomic.Int32
	s := NewSampler("panics", oneCatalog, func(_ context.Context, key string, _ []*ListResult) (string, error) {
		if key == "bad" {
			runs.Add(1)
			panic("boom")
		}
		return "ok:" + key, nil
	})
	for range 2 {
		out := s.Batch(ctx, c, []string{"good", "bad"})
		if r := out["good"]; r == nil || r.Err != nil || r.Value != "ok:good" {
			t.Errorf("good = %+v", r)
		}
		if r := out["bad"]; r == nil || r.Err == nil || !strings.Contains(r.Err.Error(), "panicked: boom") {
			t.Errorf("bad = %+v, want the panic as an error", r)
		}
	}
	if got := runs.Load(); got != 2 {
		t.Errorf("the panicking loader ran %d times, want 2 (a failure is never cached)", got)
	}
}

type explosive struct{}

func (explosive) MarshalJSON() ([]byte, error) { panic("marshal boom") }

// TestSamplePanicOutsideTheLoaderIsAnError_Redis: the worker goroutine also
// runs the value's own JSON methods; a panic there is the key's error too.
func TestSamplePanicOutsideTheLoaderIsAnError_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	s := NewSampler("explosive", oneCatalog, func(context.Context, string, []*ListResult) (explosive, error) {
		return explosive{}, nil
	})
	if _, err := s.Sample(ctx, c, "users"); err == nil || !strings.Contains(err.Error(), "panicked: marshal boom") {
		t.Fatalf("err = %v, want the panic as an error", err)
	}
}

// TestSampleWaiterSurvivesLeadersCancellation_Redis: concurrent callers of
// one key share one loader run, which uses the first caller's context. When
// that caller goes away, the others must still get the value.
func TestSampleWaiterSurvivesLeadersCancellation_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	entered := make(chan struct{})
	var once sync.Once
	s := NewSampler("leader-leaves", oneCatalog, func(lctx context.Context, _ string, _ []*ListResult) (int, error) {
		once.Do(func() { close(entered) })
		select {
		case <-lctx.Done():
			return 0, lctx.Err()
		case <-time.After(100 * time.Millisecond):
			return 7, nil
		}
	})
	leaderCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { _, _ = s.Sample(leaderCtx, c, "users") })
	<-entered
	var (
		got int
		err error
	)
	wg.Go(func() { got, err = s.Sample(ctx, c, "users") })
	time.Sleep(20 * time.Millisecond) // let the second caller join; if it did not, it runs the loader itself
	cancel()
	wg.Wait()
	if got != 7 || err != nil {
		t.Fatalf("second caller got (%d, %v), want (7, nil)", got, err)
	}
}

func TestSampleLoaderErrorIsReturnedAndNotCached_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	sentinel := errors.New("db down")
	var runs atomic.Int64
	s := NewSampler("flaky", oneCatalog, func(context.Context, string, []*ListResult) (int, error) {
		if runs.Add(1) == 1 {
			return 0, sentinel
		}
		return 42, nil
	})

	if _, err := s.Sample(ctx, c, "users"); !errors.Is(err, sentinel) {
		t.Fatalf("first Sample: err = %v, want the loader's sentinel", err)
	}
	if n, _ := c.sampleRdb.Exists(ctx, c.idx.SampleKey("flaky")).Result(); n != 0 {
		t.Fatal("a failed loader must not leave a memo entry")
	}
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 42 || runs.Load() != 2 {
		t.Fatalf("second Sample: v=%d err=%v runs=%d, want 42 after a rerun", v, err, runs.Load())
	}
	// A string key's field is the JSON string.
	if ok, _ := c.sampleRdb.HExists(ctx, c.idx.SampleKey("flaky"), `"users"`).Result(); !ok {
		t.Fatal(`memo field "users" (JSON string) missing`)
	}
}

// TestBatchSample_ErrorsArePerKey_Redis: one key failing — here its loader —
// leaves the other keys' results intact.
func TestBatchSample_ErrorsArePerKey_Redis(t *testing.T) {
	c, _, ctx := newMemClient(t)
	sentinel := errors.New("bad company")
	s := NewSampler("per-key", oneCatalog, func(_ context.Context, key string, _ []*ListResult) (string, error) {
		if key == "bad" {
			return "", sentinel
		}
		return "ok:" + key, nil
	})
	out := s.Batch(ctx, c, []string{"good", "bad", ""})
	if r := out["good"]; r == nil || r.Err != nil || r.Value != "ok:good" {
		t.Errorf("good = %+v", r)
	}
	if r := out["bad"]; r == nil || !errors.Is(r.Err, sentinel) {
		t.Errorf("bad = %+v, want the loader's error", r)
	}
	if r := out[""]; r == nil || r.Err == nil {
		t.Errorf("empty key = %+v, want a key error", r)
	}
}
