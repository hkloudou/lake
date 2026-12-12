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

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/storage/cached"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// oneCatalog is the names function of a Sampler that reads the catalog its
// key names — the single-document case.
func oneCatalog(key string) []string { return []string{key} }

// TestNewSamplerValidates: the indicator is embedded verbatim in the Redis
// memo key "lake3:m:<indicator>", so NewSampler enforces the catalog charset
// on it; a nil names function or loader is equally a programmer error.
func TestNewSamplerValidates(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	for _, ok := range []string{"x", "user-stats", "a/b", "A-B_c", ".system/risk"} {
		NewSampler(ok, oneCatalog, loader) // must not panic
	}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic, got none", name)
			}
		}()
		fn()
	}
	for _, bad := range []string{"", "a:b", "a|b", "(paren", "has space", "a.b", "\u4e2d\u6587"} {
		mustPanic("indicator "+bad, func() { NewSampler(bad, oneCatalog, loader) })
	}
	mustPanic("nil names", func() { NewSampler[string, int]("x", nil, loader) })
	mustPanic("nil loader", func() { NewSampler[string, int]("x", oneCatalog, nil) })
}

// TestSampleField pins how a key becomes its memo hash field: the JSON of
// the string or of the tuple, so no two keys can ever share a field.
func TestSampleField(t *testing.T) {
	if got, err := sampleField("c42"); err != nil || got != `"c42"` {
		t.Errorf(`string key: got %s, %v; want "c42"`, got, err)
	}
	if got, err := sampleField([2]string{"A", "c42"}); err != nil || got != `["A","c42"]` {
		t.Errorf(`pair key: got %s, %v; want ["A","c42"]`, got, err)
	}
	if got, err := sampleField([3]string{"A", "c42", "2026-11"}); err != nil || got != `["A","c42","2026-11"]` {
		t.Errorf("triple key: got %s, %v", got, err)
	}
	if got, err := sampleField([4]string{"a", "b", "c", "d"}); err != nil || got != `["a","b","c","d"]` {
		t.Errorf("quad key: got %s, %v", got, err)
	}

	// A plain string key may be a whole catalog name.
	if got, err := sampleField("acme/c42/orders"); err != nil || got != `"acme/c42/orders"` {
		t.Errorf("string key with slashes: got %s, %v", got, err)
	}
	// Same strings, different tuple length: different keys, different fields.
	pair, _ := sampleField([2]string{"a", "b"})
	single, _ := sampleField("a")
	if pair == single {
		t.Errorf("a string key and a tuple key share the field %s", pair)
	}

	// An array literal that is one element short compiles with "" in the
	// missing slot; that must be an error, not a read of some other catalog.
	for name, bad := range map[string]func() (string, error){
		"empty string":       func() (string, error) { return sampleField("") },
		"short pair literal": func() (string, error) { return sampleField([2]string{"A"}) },
		"empty middle":       func() (string, error) { return sampleField([3]string{"A", "", "x"}) },
		"invalid utf-8":      func() (string, error) { return sampleField([2]string{"A", "\xff"}) },
		// Joined with "/", these two would name what ["a","b","c"] names.
		"slash in first":  func() (string, error) { return sampleField([2]string{"a/b", "c"}) },
		"slash in second": func() (string, error) { return sampleField([2]string{"a", "b/c"}) },
	} {
		if got, err := bad(); err == nil {
			t.Errorf("%s: expected an error, got field %s", name, got)
		}
	}
}

// TestInputsVersion pins the validity token: every input's name and newest
// tsSeq. A snapshot absorbing the deltas must not change it; a write, the
// removal of the newest write or a different set of names must.
func TestInputsVersion(t *testing.T) {
	ts := index.TimeSeqID{Timestamp: 1700000000, SeqID: 5}
	own := func(l ListResult) *ListResult { l.catalog = "A/c42/orders"; return &l }
	withDeltas := own(ListResult{Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 4}}, {TsSeq: ts}}})
	shared := &ListResult{catalog: "_common/c42/profile"}

	got := inputsVersion([]*ListResult{withDeltas, shared})
	if want := "A/c42/orders@1700000000_5,_common/c42/profile@0_0"; got != want {
		t.Fatalf("version = %q, want %q", got, want)
	}
	absorbed := own(ListResult{LatestSnap: &index.SnapInfo{StopTsSeq: ts}})
	if after := inputsVersion([]*ListResult{absorbed, shared}); after != got {
		t.Errorf("a snapshot absorbing the deltas changed the version: %q -> %q", got, after)
	}

	written := &ListResult{catalog: shared.catalog, Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000001, SeqID: 1}}}}
	if inputsVersion([]*ListResult{withDeltas, written}) == got {
		t.Error("a write to the second input must change the version")
	}
	removed := own(ListResult{Entries: withDeltas.Entries[:1]})
	if inputsVersion([]*ListResult{removed, shared}) == got {
		t.Error("removing the newest write must change the version")
	}
	if inputsVersion([]*ListResult{withDeltas, {catalog: "_common/c42/billing"}}) == got {
		t.Error("reading a different catalog must change the version")
	}
}

// TestSampleRejectsBadKeyBeforeAnything: an invalid key is reported for that
// key alone, and neither the names function nor the loader runs for it.
func TestSampleRejectsBadKeyBeforeAnything(t *testing.T) {
	c := newDeadClient(t)
	called := false
	s := NewSampler("risk",
		func(k [2]string) []string { called = true; return []string{k[0] + "/" + k[1]} },
		func(context.Context, [2]string, []*ListResult) (int, error) { called = true; return 0, nil })

	if _, err := s.Sample(context.Background(), c, [2]string{"A"}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("short key: err = %v, want an empty-element error", err)
	}
	if called {
		t.Fatal("names/loader must not run for an invalid key")
	}
}

// TestSampleWithoutClientOrCatalogs: the remaining misuse cases are per-key
// errors, never panics.
func TestSampleWithoutClientOrCatalogs(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	if _, err := NewSampler("x", oneCatalog, loader).Sample(context.Background(), nil, "users"); err == nil {
		t.Error("nil Client: expected an error")
	}

	c := newDeadClient(t)
	none := NewSampler("x", func(string) []string { return nil }, loader)
	if _, err := none.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "reads no catalog") {
		t.Errorf("no catalogs: err = %v", err)
	}

	// A names function that produces an invalid catalog name: the listing
	// reports it, and the loader never runs.
	ran := false
	bad := NewSampler("x", func(k string) []string { return []string{k + "//profile"} },
		func(context.Context, string, []*ListResult) (int, error) { ran = true; return 0, nil })
	if _, err := bad.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
		t.Errorf("invalid catalog name: err = %v", err)
	}
	if ran {
		t.Error("loader must not run when an input failed to list")
	}
}

// TestBatchSample_EmptyAndDuplicateKeys: no keys in, empty map out; a key
// given twice is one entry.
func TestBatchSample_EmptyAndDuplicateKeys(t *testing.T) {
	c := newDeadClient(t)
	s := NewSampler("x", oneCatalog, func(context.Context, string, []*ListResult) (int, error) { return 0, nil })
	if out := s.Batch(context.Background(), c, nil); len(out) != 0 {
		t.Fatalf("expected empty result, got %v", out)
	}
	// The index Redis is unreachable here, so each key reports the listing
	// error — once per distinct key.
	out := s.Batch(context.Background(), c, []string{"a", "b", "a"})
	if len(out) != 2 || out["a"] == nil || out["a"].Err == nil || out["b"] == nil || out["b"].Err == nil {
		t.Fatalf("expected one error entry per distinct key, got %+v", out)
	}
}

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

// TestSampleRecomputesWhenAnyInputChanges is the Sampler's contract in
// one test: the value is cached while every catalog it reads is unchanged,
// and a write to ANY of them — the tenant's own or the shared one —
// recomputes it.
func TestSampleRecomputesWhenAnyInputChanges(t *testing.T) {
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

// TestSampleSurvivesSnapshot: a read that turns the deltas into a
// snapshot changes how the document is stored, not what it says — the cached
// value stays valid.
func TestSampleSurvivesSnapshot(t *testing.T) {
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
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "users"); return snap != nil }) {
		t.Fatal("snapshot not persisted")
	}
	if l := c.List(ctx, "users"); l.Err != nil || len(l.Entries) != 0 || l.LatestSnap == nil {
		t.Fatalf("test setup: the listing must now be snapshot-only, got %+v", l)
	}
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 7 || runs.Load() != 1 {
		t.Fatalf("Sample after snapshot: v=%d err=%v runs=%d, want the cached 7", v, err, runs.Load())
	}
}

// TestSampleNamesArePartOfTheVersion: two Samplers sharing an
// indicator and a key but reading different catalogs never serve each
// other's entry — which is also what happens when a names function is
// edited and redeployed.
func TestSampleNamesArePartOfTheVersion(t *testing.T) {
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

// TestBatchSample_HitsMissesAndSharedInput: many keys in one call —
// results come back by key, cached keys do not run the loader, and a write
// to a catalog several keys share recomputes exactly those keys.
func TestBatchSample_HitsMissesAndSharedInput(t *testing.T) {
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

// TestBatchSample_SharedInputReadConcurrently: one listing feeds every
// key that reads it, and their loaders run at the same time. A Read* stores
// the bodies it fetches on the ListResult it is given, so each loader must
// get a copy of its own. Run with -race: without the copies this test is a
// data race on the shared Entries.
func TestBatchSample_SharedInputReadConcurrently(t *testing.T) {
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

// TestBatchSample_LoaderPanicIsThatKeysError: the loader runs on a
// goroutine Batch started, where the caller's recover cannot reach it. A
// panic there must come back as that key's error: it does not end the
// process, does not fail the other keys, and is never cached.
func TestBatchSample_LoaderPanicIsThatKeysError(t *testing.T) {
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

// TestSamplePanicOutsideTheLoaderIsAnError: the worker goroutine also
// runs the value's own JSON methods; a panic there is the key's error too.
func TestSamplePanicOutsideTheLoaderIsAnError(t *testing.T) {
	c, _, ctx := newMemClient(t)
	s := NewSampler("explosive", oneCatalog, func(context.Context, string, []*ListResult) (explosive, error) {
		return explosive{}, nil
	})
	if _, err := s.Sample(ctx, c, "users"); err == nil || !strings.Contains(err.Error(), "panicked: marshal boom") {
		t.Fatalf("err = %v, want the panic as an error", err)
	}
}

// TestSampleWaiterSurvivesLeadersCancellation: concurrent callers of
// one key share one loader run, which uses the first caller's context. When
// that caller goes away, the others must still get the value — also when it
// went with a reason of its own (context.WithCancelCause), which a loader
// that reads through net/http returns as its error in place of
// context.Canceled.
func TestSampleWaiterSurvivesLeadersCancellation(t *testing.T) {
	for name, reason := range map[string]error{
		"a plain cancellation":             nil,
		"a cancellation with its own word": errors.New("the leader's client went away"),
	} {
		t.Run(name, func(t *testing.T) {
			c, _, ctx := newMemClient(t)
			entered := make(chan struct{})
			var once sync.Once
			s := NewSampler("leader-leaves", oneCatalog, func(lctx context.Context, _ string, _ []*ListResult) (int, error) {
				once.Do(func() { close(entered) })
				select {
				case <-lctx.Done():
					return 0, context.Cause(lctx)
				case <-time.After(100 * time.Millisecond):
					return 7, nil
				}
			})
			leaderCtx, cancel := context.WithCancelCause(ctx)
			var wg sync.WaitGroup
			wg.Go(func() { _, _ = s.Sample(leaderCtx, c, "users") })
			<-entered
			var (
				got int
				err error
			)
			wg.Go(func() { got, err = s.Sample(ctx, c, "users") })
			time.Sleep(20 * time.Millisecond) // let the second caller join; if it did not, it runs the loader itself
			cancel(reason)
			wg.Wait()
			if got != 7 || err != nil {
				t.Fatalf("second caller got (%d, %v), want (7, nil)", got, err)
			}
		})
	}
}

// TestSampleLoaderErrorIsReturnedAndNotCached: the caller gets the
// loader's own error (errors.Is works), nothing is written to the memo, and
// the next call runs the loader again.
func TestSampleLoaderErrorIsReturnedAndNotCached(t *testing.T) {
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

// TestBatchSample_ErrorsArePerKey: one key failing — here its loader —
// leaves the other keys' results intact.
func TestBatchSample_ErrorsArePerKey(t *testing.T) {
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

// What RemoveDelta does to derived state — snapshots and cached samples —
// pinned end to end against Redis. It is exact when the removed write is the
// catalog's newest, which is also what a poison delta amounts to: nothing
// could be computed past it. It is not exact for an older write that reads
// fine, and these tests say so.

// TestSampleAfterRemoval: a cached sample is served while the newest
// tsSeq of its inputs is unchanged. Removing the newest write changes it,
// and the sample recomputes. Removing an older write does not: the sample
// computed with that write is served until the catalog's next write.
func TestSampleAfterRemoval(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"b":2}`)

	var runs atomic.Int64
	sampler := NewSampler("views", oneCatalog,
		func(context.Context, string, []*ListResult) (int, error) { return int(runs.Add(1)), nil })
	sample := func(want int, when string) {
		t.Helper()
		if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != want {
			t.Fatalf("Sample %s: v=%d err=%v, want %d", when, v, err, want)
		}
	}
	remove := func(i int) {
		t.Helper()
		list := c.List(ctx, "users")
		if removed, err := c.RemoveDelta(ctx, "users", list.Entries[i].TsSeq.String()); err != nil || !removed {
			t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
		}
	}
	sample(1, "first")

	remove(1) // the newest
	sample(2, "after the newest write was removed (recompute)")
	sample(2, "again (cached)")

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"c":3}`)
	sample(3, "after a write (recompute)")

	remove(0) // an older one: the newest tsSeq stays
	sample(3, "after an older write was removed (still the cached value)")
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"d":4}`)
	sample(4, "after the next write (recompute)")
}

// TestSampleForeignEntryRejected: whatever sits in the memo field — an
// entry for another version, or something that is not an entry at all — is
// recomputed over, never served.
func TestSampleForeignEntryRejected(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)

	for name, planted := range map[string]string{
		"other version": `{"v":"users@1_1","d":111}`,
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

// TestSampleEmptyCatalogCachesOnce: the sample of a still-empty catalog is a
// legitimate cacheable value — the loader must run once, not on every call.
func TestSampleEmptyCatalogCachesOnce(t *testing.T) {
	c, _, ctx := newMemClient(t)

	var runs atomic.Int32
	sampler := NewSampler("empty-ind", oneCatalog, func(context.Context, string, []*ListResult) (string, error) {
		runs.Add(1)
		return "empty-result", nil
	})

	for i := 0; i < 3; i++ {
		v, err := sampler.Sample(ctx, c, "no-such-catalog")
		if err != nil || v != "empty-result" {
			t.Fatalf("Sample #%d: v=%q err=%v", i, v, err)
		}
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("loader ran %d times for an unchanged empty catalog, want 1", n)
	}
}

// TestCacheTier models the intended split deployment and pins the eviction
// characteristics that decide whether an allkeys-lru cache tier can bound itself:
//
//   - index Redis (DB 13): authoritative, must persist.
//   - cache Redis (DB 14): the snap/delta byte cache (storage/cached) AND the
//     sample memo (WithSampleCacheRedis) — both rebuildable.
//
// The two caches behave differently under allkeys-lru, and the test asserts it:
//   - snap byte cache: one STRING per object WITH a TTL → TTL > 0, so it expires
//     and evicts per key (LRU-friendly, self-bounding).
//   - sample memo: one HASH per indicator with NO key TTL → TTL == -1. A hot hash
//     resists LRU and grows one field per sample key forever; bound it another way.
//
// Non-destructive: a unique prefix + targeted cleanup, never FlushDB.
func TestCacheTier(t *testing.T) {
	idx := redisTestDB(t, 13)   // index tier
	cache := redisTestDB(t, 14) // cache tier
	prefix := testPrefix(t)
	snapNS := prefix + "|snaps" // cached.Wrap namespace → keys are lake3:c:<snapNS>:*
	cleanupKeys(t, idx, prefix+":*", "lake3:c:"+snapNS+":*")
	cleanupKeys(t, cache, prefix+":*", "lake3:c:"+snapNS+":*")

	ctx := context.Background()

	// Snap byte cache → cache tier (DB 14): a snapshot save is a Put through the
	// storage/cached wrapper, whose write-through warms the tier with a TTL'd
	// string keyed by the object path.
	store := mem.New()
	wrapped := cached.Wrap(snapNS, store.Bucket("snaps"), cached.NewRedisCache(cache, time.Hour))
	snapPath := "ab/cd/100.snap"
	if err := wrapped.Put(ctx, snapPath, []byte(`{"a":1}`)); err != nil {
		t.Fatalf("snap Put: %v", err)
	}

	// Sample memo → cache tier (DB 14) via WithSampleCacheRedis.
	c := testClient(prefix, idx, memResolver(), WithSampleCacheRedis(cache))
	daily := NewSampler("daily", oneCatalog, func(context.Context, string, []*ListResult) (int, error) { return 42, nil })
	if _, err := daily.Sample(ctx, c, "users"); err != nil {
		t.Fatalf("Sample: %v", err)
	}

	snapKey := "lake3:c:" + snapNS + ":" + snapPath
	memoKey := c.idx.SampleKey("daily")

	// Both land on the cache tier (DB 14)...
	if n, _ := cache.Exists(ctx, snapKey).Result(); n != 1 {
		t.Fatalf("snap byte cache missing on cache tier (DB14): %s", snapKey)
	}
	if n, _ := cache.Exists(ctx, memoKey).Result(); n != 1 {
		t.Fatalf("sample memo missing on cache tier (DB14): %s", memoKey)
	}
	// ...and never leak onto the authoritative index tier (DB 13).
	if n, _ := idx.Exists(ctx, snapKey, memoKey).Result(); n != 0 {
		t.Fatalf("cache data leaked onto the index tier (DB13): %d of 2 keys present", n)
	}

	// The eviction contract that makes (or breaks) an allkeys-lru tier:
	// snap bytes carry a per-key TTL; the sample memo hash has none.
	if ttl, _ := cache.TTL(ctx, snapKey).Result(); ttl <= 0 {
		t.Errorf("snap byte cache TTL = %v, want > 0 (per-key expiry, LRU-friendly)", ttl)
	}
	if ttl, _ := cache.TTL(ctx, memoKey).Result(); ttl >= 0 {
		t.Errorf("sample memo TTL = %v, want < 0 (no expiry — resists LRU, grows unbounded)", ttl)
	}
}

// TestBatchSample_ACancelledBatchStartsNoMoreLoaders: Batch runs ten loaders
// at a time. Once its context is done it starts no further one: the keys
// that are left get the context's error, and the call returns when the
// loaders already running do.
func TestBatchSample_ACancelledBatchStartsNoMoreLoaders(t *testing.T) {
	c, store, _ := newMemClient(t)
	var keys []string
	for i := 0; i < 40; i++ {
		keys = append(keys, fmt.Sprintf("c%d", i))
		writeDelta(t, c, store, keys[i], "/", MergeTypeReplace, `{"n":1}`)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started atomic.Int64
	running := make(chan struct{}, len(keys))
	slow := NewSampler("slow", oneCatalog, func(ctx context.Context, _ string, _ []*ListResult) (int, error) {
		started.Add(1)
		running <- struct{}{}
		<-ctx.Done() // a loader that ends when it is told to
		return 0, ctx.Err()
	})
	go func() {
		for i := 0; i < 10; i++ {
			<-running // the first ten are under way
		}
		cancel()
	}()

	out := slow.Batch(ctx, c, keys)
	if got := started.Load(); got != 10 {
		t.Errorf("%d loaders were started, want the 10 that ran before the cancellation", got)
	}
	if len(out) != len(keys) {
		t.Fatalf("%d results, want %d", len(out), len(keys))
	}
	for key, r := range out {
		if !errors.Is(r.Err, context.Canceled) {
			t.Errorf("key %s: %v, want the context's error", key, r.Err)
		}
	}
}
